package io.railyard.spark

import java.time.ZoneId

import org.apache.spark.sql.{DataFrame, SparkSession}

/** Where a partner's location code points to. */
final case class Place(locationId: Int, zone: String) {
  def zoneId: ZoneId = ZoneId.of(zone)
}

/** Master data from the warehouse (loaded by ry02). Small enough to travel with the code to the executors. */
trait Reference extends Serializable {

  def table(spark: SparkSession, name: String): DataFrame

  /** Code system and code to place. Only active entries: a retired code is an unknown code. */
  final def crosswalk(spark: SparkSession): Map[(String, String), Place] = {
    val places = table(spark, "ref.location_xref")
      .where("active")
      .select("code_system", "code", "location_id")
      .join(table(spark, "ref.locations").where("active").select("location_id", "timezone"), "location_id")
      .select("code_system", "code", "location_id", "timezone")
      .collect()
      .map(row => (row.getString(0), row.getString(1)) -> Place(row.getInt(2), row.getString(3)))
      .toMap
    // Without this, an empty table would turn every single record into a reject.
    if (places.isEmpty) throw new IllegalStateException("there are no locations yet: run ry02_reference_data")
    places
  }
}

object Reference {

  /** @param env
    *   WAREHOUSE_JDBC_URL, WAREHOUSE_USER and WAREHOUSE_PASSWORD, needed only when a table is read
    */
  def warehouse(env: Map[String, String]): Reference = new Reference {
    override def table(spark: SparkSession, name: String): DataFrame = {
      Lineage.reads("warehouse", name)
      spark.read
        .format("jdbc")
        .option("url", env("WAREHOUSE_JDBC_URL"))
        .option("user", env("WAREHOUSE_USER"))
        .option("password", env("WAREHOUSE_PASSWORD"))
        .option("dbtable", name)
        .load()
    }
  }
}
