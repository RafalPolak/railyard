package io.railyard.jobs

import java.nio.file.{Files, Path}
import java.sql.{DriverManager, SQLException}
import java.time.{Instant, LocalDate}
import scala.jdk.CollectionConverters._

import io.railyard.spark.Lineage
import org.scalatest.BeforeAndAfterAll

/** Gold to the marts: H2 with the tables of the real migration, and the statements that Postgres gets. */
class MartExportTest extends JobSuite with BeforeAndAfterAll {

  import spark.implicits._

  private val url = "jdbc:h2:mem:warehouse;MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;NON_KEYWORDS=DAY"
  private lazy val warehouse = DriverManager.getConnection(url, "warehouse", "")

  override protected def settings: Map[String, String] =
    Map("WAREHOUSE_JDBC_URL" -> url, "WAREHOUSE_USER" -> "warehouse", "WAREHOUSE_PASSWORD" -> "")

  private def execute(sql: String): Unit = {
    warehouse.createStatement().execute(sql)
    ()
  }

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    execute("CREATE SCHEMA mart")
    // The real definitions of the marts, from whichever migration they are in
    val migrations = Files
      .list(Path.of("../db-migrations/warehouse"))
      .toList
      .asScala
      .map(_.toString)
      .filter(_.contains("V"))
      .toSeq
    val statements =
      migrations.flatMap(file => Files.readString(Path.of(file)).replaceAll("(?m)--.*$", "").split(";"))
    statements
      .map(_.trim.replace("timestamptz", "timestamp with time zone"))
      .filter(_.startsWith("CREATE TABLE mart."))
      .foreach(execute)
  }

  override protected def beforeEach(): Unit = {
    super.beforeEach()
    execute("DELETE FROM mart.yard_dwell_daily")
    execute("DELETE FROM mart.yard_track_occupancy_hourly")
  }

  override protected def afterAll(): Unit = {
    warehouse.close()
    super.afterAll()
  }

  private def query(sql: String): Seq[String] = {
    val rows = warehouse.createStatement().executeQuery(sql)
    Iterator.continually(rows).takeWhile(_.next()).map(_.getString(1)).toSeq
  }

  private def yard(day: String, in: Long) =
    YardDayRow(1, LocalDate.parse(day), in, 0, 0, in, None, Some(7.5), 0, 0, 0)

  private val tables = """"tables": ["gold.yard_dwell_daily", "gold.yard_track_occupancy_hourly"]"""

  test("only the affected days are replaced, and nothing is left behind") {
    Tables.YardDay.insertNew(Seq(yard("2026-03-27", 1), yard("2026-03-28", 2)).toDF(), Seq("day"))
    val hours = Seq("2026-03-27T23:00:00Z", "2026-03-28T00:00:00Z").map(Instant.parse)
    Tables.TrackHour.insertNew(hours.map(TrackHourRow(1, 7, _, 2.5, 1)).toDF(), Seq("hour_utc"))
    runWith(MartExport, s"{$tables}").rowsOut shouldBe 4
    Lineage.outputs should contain("warehouse:mart.yard_dwell_daily")
    query("SELECT wagons_in FROM mart.yard_dwell_daily ORDER BY day") shouldBe Seq("1", "2")
    query("SELECT dwell_p50_h FROM mart.yard_dwell_daily") shouldBe Seq(null, null)

    // Gold moves on, but only one of the days is exported
    Tables.YardDay.upsert(Seq(yard("2026-03-27", 10), yard("2026-03-28", 20)).toDF(), Seq("day"))
    execute("UPDATE mart.yard_track_occupancy_hourly SET track = 99")
    runWith(MartExport, s"""{$tables, "affected_dates": ["2026-03-28"]}""").rowsOut shouldBe 2
    query("SELECT wagons_in FROM mart.yard_dwell_daily ORDER BY day") shouldBe Seq("1", "20")
    query("SELECT track FROM mart.yard_track_occupancy_hourly ORDER BY hour_utc") shouldBe Seq("99", "7")
    query("SELECT table_name FROM information_schema.tables WHERE table_name LIKE 'staging%'") shouldBe empty
  }

  test("if one table fails, all of them keep their old numbers") {
    Tables.YardDay.insertNew(Seq(yard("2026-03-27", 1)).toDF(), Seq("day"))
    runWith(MartExport, s"{$tables}")
    Tables.YardDay.upsert(Seq(yard("2026-03-27", 5)).toDF(), Seq("day"))
    val twice = TrackHourRow(1, 7, Instant.parse("2026-03-27T10:00:00Z"), 1, 1)
    Tables.TrackHour.replaceWhere(Seq(twice, twice).toDF(), $"hour_utc" >= "2026-03-27")
    a[SQLException] should be thrownBy runWith(MartExport, s"{$tables}")
    query("SELECT wagons_in FROM mart.yard_dwell_daily") shouldBe Seq("1")
  }

  test("every gold table that has a mart fits into it") {
    val exported = query(
      "SELECT table_name FROM information_schema.tables WHERE table_schema = 'mart'"
    ).toSet - "dq_scorecard"
    exported shouldBe (Tables.Gold.map(_.name.stripPrefix("gold.")).toSet - "train_punctuality")
    runWith(
      MartExport,
      exported.map(name => s""""gold.$name"""").mkString("""{"tables": [""", ", ", "]}")
    ).rowsOut shouldBe 0
  }

  test("a table that does not exist is an error") {
    an[IllegalArgumentException] should be thrownBy runWith(MartExport, """{"tables": ["gold.typo"]}""")
  }
}
