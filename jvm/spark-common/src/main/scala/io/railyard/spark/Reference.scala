package io.railyard.spark

import java.time.ZoneId

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.slf4j.LoggerFactory

/** Where a partner's location code points to. */
final case class Place(locationId: Int, zone: String) {

  /** For converting the local times that some partners send. */
  def zoneId: ZoneId = ZoneId.of(zone)
}

/** Without the master data nobody can tell where anything has happened. On a brand-new stack that is a matter
  * of minutes.
  */
final class NoPlacesYet extends IllegalStateException("there are no locations yet: run ry02_reference_data")

/** Master data from the warehouse (loaded by ry02). Small enough to travel with the code to the executors. */
trait Reference extends Serializable {

  /** A table with its schema, for example `ref.locations`. */
  def table(spark: SparkSession, name: String): DataFrame

  /** Code system and code to place. Only active entries: a retired code is an unknown code.
    *
    * @throws NoPlacesYet
    *   if there is not a single one. Otherwise every record would become a reject
    */
  final def crosswalk(spark: SparkSession): Map[(String, String), Place] = {
    val places = table(spark, "ref.location_xref")
      .where("active")
      .select("code_system", "code", "location_id")
      .join(table(spark, "ref.locations").where("active").select("location_id", "timezone"), "location_id")
      .select("code_system", "code", "location_id", "timezone")
      .collect()
      .map(row => (row.getString(0), row.getString(1)) -> Place(row.getInt(2), row.getString(3)))
      .toMap
    if (places.isEmpty) throw new NoPlacesYet
    Reference.log.info(s"${places.size} location codes are known")
    places
  }
}

/** Where the master data comes from. */
object Reference {

  private val log = LoggerFactory.getLogger(classOf[Reference])

  /** Reads the tables of the warehouse when somebody asks for them.
    *
    * @param env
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
