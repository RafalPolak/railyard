package io.railyard.jobs

import java.sql.{Connection, DriverManager}
import java.time.Instant
import scala.jdk.CollectionConverters._

import io.railyard.jobs.SimulatedFeeds.Clean
import io.railyard.sim.feed.{FeedItem, Target}
import io.railyard.sim.publish.Endpoints
import io.railyard.spark.{JobResult, NoNewData, Reference}
import org.apache.spark.sql.{DataFrame, SparkSession}

/** The legacy database (H2 with the statements that Postgres gets) to `silver.dim_wagon`. */
class FleetHistoryTest extends JobSuite {

  import spark.implicits._

  private val url = "jdbc:h2:mem:fleet;MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE"
  private var database: Connection = _

  override protected def settings: Map[String, String] =
    Map("TMS_JDBC_URL" -> url, "TMS_USER" -> "tms", "TMS_PASSWORD" -> "secret")

  override protected def beforeEach(): Unit = {
    super.beforeEach()
    if (database != null) database.close()
    database = DriverManager.getConnection(url, "tms", "secret")
  }

  private def write(rows: Seq[FeedItem.RowChange]): Unit = {
    val publisher =
      Endpoints
        .fromEnvironment(Map("SIM_TMS_URL" -> url, "LEGACY_TMS_PASSWORD" -> "secret").asJava)
        .connect(Target.TMS)
    try rows.foreach(publisher.publish)
    finally publisher.close()
  }

  private def execute(sql: String): Unit = {
    val statement = database.createStatement()
    try statement.execute(sql)
    finally statement.close()
    ()
  }

  /** One run of ry10. Returns the watermark that it would store. */
  private def load(watermark: String): String = {
    val params = if (watermark.isEmpty) "{}" else s"""{"watermark": $watermark}"""
    val next = runWith(FleetExtract, params).details("watermark").toString
    runWith(FleetScd2, params)
    next
  }

  private type State = (String, String, Double, String, String, Boolean)

  private def current: Set[State] = table("silver.dim_wagon")
    .where("is_current")
    .select("wagon_no", "type_code", "payload_t", "keeper_code", "maintenance_status", "is_deleted")
    .as[State]
    .collect()
    .toSet

  private val truth: Seq[Map[String, String]] = Clean.truth("fleet.csv")

  private val trueStates: Set[State] = truth.map { row =>
    (
      row("wagon_no"),
      row("type_code"),
      row("payload_t").toDouble,
      row("keeper_code"),
      row("status"),
      row("deleted").toBoolean
    )
  }.toSet

  /** How often a value has changed per wagon, plus one: comparable with the rows of the source table. */
  private def periods(column: String): Map[String, Int] = table("silver.dim_wagon")
    .where("NOT is_deleted")
    .select($"wagon_no", $"valid_from", $"$column")
    .as[(String, Instant, String)]
    .collect()
    .groupBy(_._1)
    .map { case (wagon, versions) =>
      val values = versions.sortBy(_._2).map(_._3)
      wagon -> (1 + values.zip(values.drop(1)).count { case (before, after) => before != after })
    }

  test("the history of the fleet is the true one, read in portions and with a look for missing wagons") {
    val (before, after) = Clean.rows.splitAt(Clean.rows.size - 40)
    write(before)
    val watermark = load("")
    write(after)
    load(watermark)
    // Until the weekly comparison nobody knows about the scrapped wagons
    current.count(_._6) shouldBe 0
    run(FleetReconcile).rowsOut shouldBe trueStates.count(_._6)
    current shouldBe trueStates
    periods("keeper_code") shouldBe truth.map(row => row("wagon_no") -> row("keepers").toInt).toMap
    periods("maintenance_status") shouldBe truth.map(row => row("wagon_no") -> row("statuses").toInt).toMap

    val work = Clean.workList(Clean.files.take(1))
    val audit = runWith(DqAudit, s"""{"work": "$work", "datasets": ["silver.dim_wagon"]}""")
    audit.checks.filterNot(_.passed) shouldBe empty
    an[NoNewData] should be thrownBy run(FleetReconcile)
  }

  test("reading everything again, or reading it at once, leads to the same history") {
    write(Clean.rows.filterNot(_.deletion).filterNot(_.values.get("changed_at") != null))
    write(Clean.rows.filter(_.values.get("changed_at") != null).distinctBy(_.values.get("wagon_no")))
    val watermark = load("")
    val once = content("silver.dim_wagon")
    load("")
    content("silver.dim_wagon") shouldBe once
    // The overlap holds only rows that we know
    (the[NoNewData] thrownBy load(watermark)).getMessage should include("nothing has changed")
    beforeEachButKeepDatabase()
    load(watermark.replaceAll("\"20", "\"19")) // a watermark from another century
    content("silver.dim_wagon") shouldBe once
  }

  private def beforeEachButKeepDatabase(): Unit = {
    spark.sql("DROP TABLE lake.silver.dim_wagon PURGE")
    spark.sql("DROP TABLE lake.bronze.wagon_master_changes PURGE")
    ()
  }

  // --- One wagon ------------------------------------------------------------------------------

  private def keeper(since: String, code: String, updated: String = "2026-03-01T00:00:00Z"): FleetChangeRow =
    change("wagon_keeper", since, updated).copy(keeper_code = Some(code))

  private def change(table: String, since: String, updated: String = "2026-03-01T00:00:00Z"): FleetChangeRow =
    FleetChangeRow(table, "1", "UPSERT", day(since), None, None, None, None, Instant.parse(updated), asOf)

  private def day(date: String): Instant = Instant.parse(s"${date}T00:00:00Z")

  /** Start, end, keeper and whether the wagon is gone. */
  private def history(changes: FleetChangeRow*): Seq[(String, String, String, Boolean)] =
    FleetScd2
      .history(changes.toDF())
      .orderBy("valid_from")
      .selectExpr(
        "string(date(valid_from)) AS _1",
        "coalesce(string(date(valid_to)), '') AS _2",
        "coalesce(keeper_code, '?') AS _3",
        "is_deleted AS _4"
      )
      .as[(String, String, String, Boolean)]
      .collect()
      .toSeq

  test("a new wagon has one open version") {
    history(keeper("2026-01-01", "RA")) shouldBe Seq(("2026-01-01", "", "RA", false))
  }

  test("two changes in one batch are two versions, whatever their order") {
    val expected = Seq(
      ("2026-01-01", "2026-02-01", "RA", false),
      ("2026-02-01", "2026-02-02", "RB", false),
      ("2026-02-02", "", "RC", false)
    )
    val changes = Seq(keeper("2026-01-01", "RA"), keeper("2026-02-01", "RB"), keeper("2026-02-02", "RC"))
    changes.permutations.foreach(order => history(order: _*) shouldBe expected)
  }

  test("a change that changes nothing is no version") {
    history(keeper("2026-01-01", "RA"), keeper("2026-02-01", "RA"), change("wagon", "2026-03-01")) shouldBe
      Seq(("2026-01-01", "", "RA", false))
  }

  test("an older change that comes late splits the version it falls into") {
    history(
      keeper("2026-01-01", "RA"),
      keeper("2026-03-01", "RC"),
      keeper("2026-02-01", "RB", "2026-03-20T00:00:00Z")
    ) shouldBe
      Seq(
        ("2026-01-01", "2026-02-01", "RA", false),
        ("2026-02-01", "2026-03-01", "RB", false),
        ("2026-03-01", "", "RC", false)
      )
  }

  test("a correction replaces what was said about the same moment") {
    history(keeper("2026-01-01", "RA"), keeper("2026-01-01", "RB", "2026-03-20T00:00:00Z")) shouldBe
      Seq(("2026-01-01", "", "RB", false))
  }

  test("a wagon that disappears is closed, and open again when it comes back") {
    val gone = change("wagon", "2026-02-01").copy(operation = "DELETE")
    val back = change("wagon", "2026-03-01").copy(operation = "RESTORE")
    history(keeper("2026-01-01", "RA"), gone) shouldBe
      Seq(("2026-01-01", "2026-02-01", "RA", false), ("2026-02-01", "", "RA", true))
    history(keeper("2026-01-01", "RA"), gone, back).last shouldBe (("2026-03-01", "", "RA", false))
  }

  // --- The source -----------------------------------------------------------------------------

  private def register(wagon: Int, updatedAt: String = "current_timestamp"): Unit =
    execute(s"INSERT INTO tms.wagon VALUES ('$wagon', 'Eanos', 66.5, '2026-01-01 00:00:00+00', $updatedAt)")

  test("a row that was committed late is still found, thanks to the overlap") {
    write(Nil)
    register(1, "TIMESTAMP WITH TIME ZONE '2026-03-01 12:00:00+00'")
    val watermark = load("")
    register(2, "TIMESTAMP WITH TIME ZONE '2026-03-01 11:56:00+00'")
    register(3, "TIMESTAMP WITH TIME ZONE '2026-03-01 11:54:00+00'") // too late for the overlap
    load(watermark) shouldBe watermark
    table("silver.dim_wagon").select("wagon_no").as[String].collect().toSet shouldBe Set("1", "2")
  }

  test("a run that failed after the extract is not mistaken for a quiet hour") {
    write(Nil)
    register(1)
    val before = load("")
    Thread.sleep(5)
    register(2)
    runWith(FleetExtract, s"""{"watermark": $before}""") // and then the merge fails, so the watermark stays
    load(before)
    table("silver.dim_wagon").select("wagon_no").as[String].collect().toSet shouldBe Set("1", "2")
  }

  test("an empty database is no news, and a suddenly empty one is suspicious") {
    write(Nil)
    an[NoNewData] should be thrownBy run(FleetExtract)
    (1 to 10).foreach(register(_))
    load("")
    execute("DELETE FROM tms.wagon WHERE wagon_no IN ('1', '2')")
    val loss: JobResult = run(FleetReconcile)
    (loss.rowsIn, loss.rowsOut) shouldBe ((8L, 2L))
    register(1)
    val nextWeek = context()
    FleetReconcile
      .run(nextWeek.copy(args = nextWeek.args.copy(asOf = asOf.plusSeconds(7 * 86400))))
      .rowsOut shouldBe 1
    current.filter(_._6).map(_._1) shouldBe Set("2")
    execute("DELETE FROM tms.wagon")
    (the[IllegalStateException] thrownBy run(FleetReconcile)).getMessage should include("broken source")
    current.count(_._6) shouldBe 1
  }

  test("without its address the job says so") {
    val lost = context().copy(settings = Map.empty)
    (the[IllegalArgumentException] thrownBy FleetExtract.run(lost)).getMessage should include("TMS_JDBC_URL")
  }

  // --- Consignment notes -----------------------------------------------------------------------

  private val notes = Clean.rows.filter(_.table == "consignment")

  private def loadNotes(watermark: String = "{}"): JobResult = runWith(ConsignmentsSilver, watermark)

  test("every consignment note arrives once, with places that we know") {
    write(notes)
    val first = loadNotes()
    first.checks.filterNot(_.passed) shouldBe empty
    val truth = Clean
      .truth("consignments.csv")
      .map { row =>
        (
          row("wagon_no"),
          row("origin_location_id").toInt,
          row("destination_location_id").toInt,
          Instant.parse(row("released_at"))
        )
      }
      .toSet
    table("silver.consignment")
      .select("wagon_no", "origin_id", "destination_id", "released_at")
      .as[(String, Int, Int, Instant)]
      .collect()
      .toSet shouldBe truth

    val watermark = first.details("watermark").toString
    an[NoNewData] should be thrownBy loadNotes(s"""{"watermark": $watermark}""")
    execute("INSERT INTO tms.consignment VALUES ('CN1', '310453753397', 'XA10110', 'XA99999', now(), now())")
    val second = loadNotes(s"""{"watermark": $watermark}""")
    second.checks.filterNot(_.passed).map(_.check) shouldBe Seq("destination_is_known")
    table("silver.consignment").where("consignment_no = 'CN1' AND destination_id IS NULL").count() shouldBe 1
    table("silver.consignment").count() shouldBe truth.size + 1
  }

  test("until the master data has arrived, the notes wait for a later run") {
    write(notes.take(3))
    val nowhere = new Reference {
      override def table(spark: SparkSession, name: String): DataFrame = reference(name).where("false")
    }
    val early = context().copy(reference = nowhere)
    val reason = (the[NoNewData] thrownBy ConsignmentsSilver.run(early)).getMessage
    reason shouldBe "there are no locations yet: run ry02_reference_data"
    loadNotes().rowsOut shouldBe 3
  }
}
