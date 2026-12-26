package io.railyard.spark

import java.time.Instant

import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, lit}
import org.apache.spark.sql.types.StructType

/** An Iceberg table and the three ways we write to it. None of them is a blind append, so every write can be
  * repeated.
  *
  * @param name
  *   with its namespace, for example `silver.wagon_event`
  * @param partitioning
  *   in Iceberg's SQL, for example `days(event_ts)`
  */
final case class LakeTable(name: String, schema: StructType, partitioning: Option[String] = None) {

  private val qualified = s"${LakeConfig.Catalog}.$name"

  def createIfMissing(spark: SparkSession): Unit = {
    spark.sql(s"CREATE NAMESPACE IF NOT EXISTS ${LakeConfig.Catalog}.${name.takeWhile(_ != '.')}")
    val partitioned = partitioning.fold("")(by => s"PARTITIONED BY ($by)")
    // Runs for different hours may write at the same time. With snapshot isolation only the same rows collide.
    val properties = "TBLPROPERTIES ('write.merge.isolation-level' = 'snapshot')"
    spark.sql(
      s"CREATE TABLE IF NOT EXISTS $qualified (${schema.toDDL}) USING iceberg $partitioned $properties"
    )
    ()
  }

  def read(spark: SparkSession): DataFrame = {
    createIfMissing(spark)
    Lineage.reads(LakeConfig.Catalog, name)
    spark.table(qualified)
  }

  /** The snapshot that readers saw at a moment, also if it was rolled back later. Nothing if the table had no
    * data yet.
    */
  def snapshotAt(spark: SparkSession, moment: Instant): Option[Long] = {
    createIfMissing(spark)
    spark
      .table(s"$qualified.history")
      .where(col("made_current_at") <= moment)
      .orderBy(col("made_current_at").desc)
      .select("snapshot_id")
      .head(1)
      .headOption
      .map(_.getLong(0))
  }

  /** The table as it was then. */
  def readSnapshot(spark: SparkSession, snapshot: Option[Long]): DataFrame = {
    Lineage.reads(LakeConfig.Catalog, name)
    snapshot.fold(spark.table(qualified).limit(0))(id =>
      spark.sql(s"SELECT * FROM $qualified VERSION AS OF $id")
    )
  }

  private def columnsOf(rows: DataFrame): DataFrame = rows.select(schema.fieldNames.map(rows(_)).toSeq: _*)

  /** The same values in the table and in the source `s`, where missing equals missing. */
  private def matching(columns: Seq[String]): Column =
    columns.map(column => col(s"$qualified.$column") <=> col(s"s.$column")).reduce(_ && _)

  /** Adds the rows whose key is not there yet. For facts that never change. */
  def insertNew(rows: DataFrame, key: Seq[String]): Unit = {
    createIfMissing(rows.sparkSession)
    Lineage.writes(LakeConfig.Catalog, name)
    columnsOf(rows)
      .dropDuplicates(key)
      .as("s")
      .mergeInto(qualified, matching(key))
      .whenNotMatched()
      .insertAll()
      .merge()
  }

  /** Makes the rows of a scope equal to `rows`: inserts, updates and deletes in one commit, and touches only
    * what differs.
    *
    * @param scope
    *   the key values that `rows` speaks about. What the table has for them and `rows` has not is deleted
    */
  def synchronize(rows: DataFrame, key: Seq[String], scope: DataFrame): Unit = {
    createIfMissing(rows.sparkSession)
    Lineage.writes(LakeConfig.Catalog, name)
    val columns = schema.fieldNames.toSeq
    val wanted = columnsOf(rows).withColumn("_wanted", lit(true))
    val obsolete = rows.sparkSession
      .table(qualified)
      .join(scope.distinct(), scope.columns.toSeq, "left_semi")
      .join(wanted.select(key.map(col): _*), key, "left_anti")
      .withColumn("_wanted", lit(false))
    val values = columns.map(column => column -> col(s"s.$column")).toMap
    wanted
      .unionByName(obsolete)
      .as("s")
      .mergeInto(qualified, matching(key))
      .whenMatched(!col("s._wanted"))
      .delete()
      .whenMatched(!matching(columns))
      .update(values)
      .whenNotMatched()
      .insert(values)
      .merge()
  }

  /** Inserts or updates by key, and never deletes. */
  def upsert(rows: DataFrame, key: Seq[String]): Unit = synchronize(rows, key, rows.select(key.map(col): _*))

  /** Replaces everything that matches the condition, in one commit. The condition has to cover whole
    * partitions.
    */
  def replaceWhere(rows: DataFrame, condition: Column): Unit = {
    createIfMissing(rows.sparkSession)
    Lineage.writes(LakeConfig.Catalog, name)
    columnsOf(rows).writeTo(qualified).overwrite(condition)
  }

  // --- Write-Audit-Publish (ADR-0008) ---------------------------------------------------------

  /** Writes like [[replaceWhere]], but where nobody can see it: on a branch that starts at the published
    * state. A retry starts the branch again. If a run fails for good, its branch goes with the next expiry of
    * snapshots after a week.
    */
  def draft(branch: String, rows: DataFrame, condition: Column): Unit = {
    val spark = rows.sparkSession
    createIfMissing(spark)
    Lineage.writes(LakeConfig.Catalog, name)
    // Not CREATE OR REPLACE, which refuses a table that has never been published
    spark.sql(s"ALTER TABLE $qualified DROP BRANCH IF EXISTS $branch")
    spark.sql(s"ALTER TABLE $qualified CREATE BRANCH $branch RETAIN 7 DAYS")
    columnsOf(rows).writeTo(s"$qualified.branch_$branch").overwrite(condition)
  }

  /** Lets a session with `spark.wap.branch` write to its branch, which starts at the published state. */
  def openBranch(spark: SparkSession, branch: String): Unit = {
    createIfMissing(spark)
    spark.sql(s"ALTER TABLE $qualified SET TBLPROPERTIES ('write.wap.enabled' = 'true')")
    dropBranch(spark, branch)
    spark.sql(s"ALTER TABLE $qualified CREATE BRANCH $branch RETAIN 7 DAYS")
    ()
  }

  def dropBranch(spark: SparkSession, branch: String): Unit = {
    spark.sql(s"ALTER TABLE $qualified DROP BRANCH IF EXISTS $branch")
    ()
  }

  def hasBranch(spark: SparkSession, branch: String): Boolean = refersTo(spark, branch).isDefined

  /** The snapshot that readers see now. */
  def current(spark: SparkSession): Option[Long] = {
    createIfMissing(spark)
    refersTo(spark, "main")
  }

  private def refersTo(spark: SparkSession, ref: String): Option[Long] =
    spark
      .table(s"$qualified.refs")
      .where(col("name") === ref)
      .select("snapshot_id")
      .head(1)
      .headOption
      .map(_.getLong(0))

  def hasSnapshot(spark: SparkSession, id: Long): Boolean =
    !spark.table(s"$qualified.snapshots").where(col("snapshot_id") === id).isEmpty

  /** Readers see an earlier state again. What was written since stays in the history until it expires. */
  def rollbackTo(spark: SparkSession, id: Long): Unit = {
    Lineage.writes(LakeConfig.Catalog, name)
    spark.sql(s"CALL ${LakeConfig.Catalog}.system.rollback_to_snapshot('$qualified', $id)")
    ()
  }

  /** Deletes all rows with one of these values. Row by row, so they need not fill whole partitions.
    *
    * @param also
    *   an SQL condition that they have to fulfil too
    */
  def deleteAll(spark: SparkSession, column: String, values: Seq[String], also: String = "true"): Unit = {
    createIfMissing(spark)
    Lineage.writes(LakeConfig.Catalog, name)
    val list = values.map(value => "'" + value.replace("'", "''") + "'").mkString(", ")
    if (values.nonEmpty) spark.sql(s"DELETE FROM $qualified WHERE $column IN ($list) AND $also")
    ()
  }

  def readDraft(spark: SparkSession, branch: String): DataFrame = {
    Lineage.reads(LakeConfig.Catalog, name)
    spark.table(s"$qualified.branch_$branch")
  }

  /** Makes the draft the truth, in one step without copying anything. Publishing twice is harmless: the
    * second time there is no branch any more.
    */
  def publish(spark: SparkSession, branch: String): Boolean = {
    createIfMissing(spark)
    val exists = hasBranch(spark, branch)
    if (exists) {
      Lineage.writes(LakeConfig.Catalog, name)
      spark.sql(s"CALL ${LakeConfig.Catalog}.system.fast_forward('$qualified', 'main', '$branch')")
      spark.sql(s"ALTER TABLE $qualified DROP BRANCH $branch")
    }
    exists
  }
}
