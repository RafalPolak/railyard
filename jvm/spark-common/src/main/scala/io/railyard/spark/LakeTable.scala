package io.railyard.spark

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
    spark.table(qualified)
  }

  private def columnsOf(rows: DataFrame): DataFrame = rows.select(schema.fieldNames.map(rows(_)).toSeq: _*)

  /** The same values in the table and in the source `s`, where missing equals missing. */
  private def matching(columns: Seq[String]): Column =
    columns.map(column => col(s"$qualified.$column") <=> col(s"s.$column")).reduce(_ && _)

  /** Adds the rows whose key is not there yet. For facts that never change. */
  def insertNew(rows: DataFrame, key: Seq[String]): Unit = {
    createIfMissing(rows.sparkSession)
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
    rows.select(schema.fieldNames.map(rows(_)).toSeq: _*).writeTo(qualified).overwrite(condition)
  }
}
