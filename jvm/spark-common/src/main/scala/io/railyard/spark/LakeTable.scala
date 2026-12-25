package io.railyard.spark

import org.apache.spark.sql.{Column, DataFrame, SparkSession}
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
    spark.sql(s"CREATE TABLE IF NOT EXISTS $qualified (${schema.toDDL}) USING iceberg $partitioned")
    ()
  }

  def read(spark: SparkSession): DataFrame = {
    createIfMissing(spark)
    spark.table(qualified)
  }

  /** Adds the rows whose key is not there yet. For facts that never change. */
  def insertNew(rows: DataFrame, key: Seq[String]): Unit = {
    val spark = rows.sparkSession
    createIfMissing(spark)
    val view = s"new_${name.replace('.', '_')}"
    rows.select(schema.fieldNames.map(rows(_)).toSeq: _*).dropDuplicates(key).createOrReplaceTempView(view)
    val sameKey = key.map(column => s"t.$column <=> s.$column").mkString(" AND ")
    spark.sql(s"MERGE INTO $qualified t USING $view s ON $sameKey WHEN NOT MATCHED THEN INSERT *")
    ()
  }

  /** Replaces everything that matches the condition, in one commit. The condition has to cover whole
    * partitions.
    */
  def replaceWhere(rows: DataFrame, condition: Column): Unit = {
    createIfMissing(rows.sparkSession)
    rows.select(schema.fieldNames.map(rows(_)).toSeq: _*).writeTo(qualified).overwrite(condition)
  }
}
