package io.railyard.spark

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.time.Instant

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/** Runs jobs against real Iceberg tables in a temporary directory. One session serves all suites of a JVM;
  * every test starts with an empty lake.
  */
trait LakeSuite extends AnyFunSuite with Matchers with BeforeAndAfterEach {

  protected lazy val spark: SparkSession = LakeSuite.session

  protected val asOf: Instant = Instant.parse("2026-03-30T06:00:00Z")

  /** Table name to its rows. Tests fill it with what ry02 would have loaded. */
  protected def reference: Map[String, DataFrame] = Map.empty

  /** What the container would get in its environment. */
  protected def settings: Map[String, String] = Map.empty

  override protected def beforeEach(): Unit = {
    super.beforeEach()
    for (
      namespace <- List("bronze", "silver", "gold", "audit")
      if spark.catalog.databaseExists(s"lake.$namespace")
    ) {
      spark.catalog.listTables(s"lake.$namespace").collect().foreach { table =>
        spark.sql(s"DROP TABLE lake.$namespace.${table.name} PURGE")
      }
    }
  }

  protected def table(name: String): DataFrame = spark.table(s"lake.$name")

  /** Everything in a table, in an order that does not depend on how it was written. */
  protected def content(name: String): Seq[String] = table(name).collect().map(_.toString).sorted.toSeq

  protected def context(params: (String, String)*): JobContext = {
    val node = new ObjectMapper().createObjectNode()
    params.foreach { case (key, value) => node.put(key, value) }
    val tables = reference
    JobContext(
      spark,
      JobArgs("test", "dag/run/task/1", asOf, node),
      new Landing("org.apache.iceberg.hadoop.HadoopFileIO", Map.empty),
      new Reference { override def table(spark: SparkSession, name: String): DataFrame = tables(name) },
      settings
    )
  }

  /** A file on disk, as text or bytes. */
  protected def write(directory: Path, name: String, content: Array[Byte]): String = {
    val file = directory.resolve(name)
    Files.write(file, content)
    file.toString
  }

  protected def write(directory: Path, name: String, content: String): String =
    write(directory, name, content.getBytes(StandardCharsets.UTF_8))
}

object LakeSuite {

  val Lake: Path = Files.createTempDirectory("lake")

  lazy val session: SparkSession = SparkSession
    .builder()
    .master("local[4]")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "1")
    // Tests have a handful of rows. Compiling code for each query would take far longer than the query.
    .config("spark.sql.codegen.wholeStage", "false")
    .config("spark.sql.adaptive.enabled", "false")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.warehouse.dir", Lake.resolve("spark").toString)
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.lake.type", "hadoop")
    .config("spark.sql.catalog.lake.warehouse", Lake.toString)
    .getOrCreate()
}
