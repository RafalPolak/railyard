package io.railyard.jobs

import java.time.LocalDate
import scala.jdk.CollectionConverters._

import io.railyard.jobs.SimulatedFeeds.Harsh
import io.railyard.spark.{JobResult, LakeTable}
import org.apache.spark.sql.DataFrame

/** The past worked out again, on branches that nobody sees until they are published. */
trait ReprocessSuite extends DelayGoldSuite {

  import spark.implicits._

  protected val allDays: Seq[String] =
    Seq("2026-03-26", "2026-03-27", "2026-03-28", "2026-03-29", "2026-03-30")

  override protected def reference: Map[String, DataFrame] = super.reference ++ Map(
    "ops.file_registry" -> Harsh.files
      .map(file => (file.sha256, file.uri, file.source, file.format, "1.0", "PARSED"))
      .toDF("sha256", "landing_uri", "source", "format", "schema_version", "status")
  )

  protected def json(days: Seq[String]): String = days.map(day => s""""$day"""").mkString("[", ",", "]")

  protected def prepare(domain: String): String =
    runWith(ReprocessPrepare, s"""{"domain": "$domain"}""").details("snapshots").toString

  protected def rebuild(domain: String, days: Seq[String]): Unit =
    days.foreach(day => runWith(ReprocessDay, s"""{"domain": "$domain", "date": "$day"}"""))

  protected def compare(domain: String, days: Seq[String], maxLoss: Int = 5): JobResult =
    runWith(
      ReprocessCompare,
      s"""{"domain": "$domain", "dates": ${json(days)}, "max_loss_percent": $maxLoss}"""
    )

  protected def finish(domain: String, snapshots: String, publish: Boolean = true): String =
    runWith(ReprocessFinish, s"""{"domain": "$domain", "publish": $publish, "snapshots": $snapshots}""")
      .details("snapshots")
      .toString

  protected def undo(domain: String, snapshots: String): JobResult =
    runWith(ReprocessUndo, s"""{"domain": "$domain", "snapshots": $snapshots}""")

  /** What a wrong rule in an earlier version of a job could have done. */
  protected def damage(table: LakeTable, condition: String): Unit = {
    spark.sql(s"DELETE FROM lake.${table.name} WHERE $condition")
    ()
  }

  protected def branches(name: String): Long = table(s"$name.refs").where("name <> 'main'").count()
}

class ReprocessTest extends ReprocessSuite {

  private val Day = "2026-03-28"
  private val events = "silver.wagon_event"

  test("wagon events: the same past gives the same events, and damage is repaired and can come back") {
    ingest(Harsh, "wagon_events", Harsh.of("wagon_events"))

    // --- What came too late for the daily run counts now, and nothing gets lost by that
    def tooLate: Long =
      table("bronze.wagon_events_rejects").where("reason_code = 'LATE_BEYOND_WINDOW'").count()
    tooLate should be > 0L
    val first = prepare("wagon_events")
    rebuild("wagon_events", allDays)
    val more = compare("wagon_events", allDays).details("changes").elements().asScala.toSeq
    val ofReports = more.filter(_.get("table").asText == "silver.wagon_event_report")
    ofReports.map(_.get("removed").asLong).sum shouldBe 0
    ofReports.map(_.get("added").asLong).sum should be > 0L
    finish("wagon_events", first)
    tooLate shouldBe 0
    val good = content(events)
    val reports = content("silver.wagon_event_report")

    // --- Nothing has changed: nothing to publish
    val calm = prepare("wagon_events")
    rebuild("wagon_events", allDays)
    val nothing = compare("wagon_events", allDays)
    withClue(nothing.details("changes"))(nothing.affectedDates shouldBe empty)
    finish("wagon_events", calm, publish = false)
    branches(events) shouldBe 0

    // --- Damage in two layers: the rebuild sees neither
    damage(Tables.WagonEvent, "event_type = 'HUMPED' AND to_date(event_ts) = '2026-03-28'")
    damage(Tables.WagonReport, "event_type = 'HUMPED' AND to_date(event_ts) = '2026-03-28'")
    val damaged = content(events)
    val before = prepare("wagon_events")
    rebuild("wagon_events", allDays)
    val found = compare("wagon_events", allDays)
    found.affectedDates shouldBe Seq(LocalDate.parse(Day))
    found.details("changes").size shouldBe 2
    found.details("problems").size shouldBe 0
    content(events) shouldBe damaged // nobody has seen anything yet
    val published = finish("wagon_events", before)
    content(events) shouldBe good
    content("silver.wagon_event_report") shouldBe reports
    branches(events) shouldBe 0
    finish("wagon_events", before) // a retry does nothing

    // --- And back
    undo("wagon_events", published).rowsOut should be > 0L
    content(events) shouldBe damaged
    undo("wagon_events", published).rowsOut shouldBe 0
  }

  test("a draft that has lost many rows is reported, and nobody publishes over the work of others") {
    ingest(Harsh, "delay_reports", Harsh.of("delay_reports"))
    val before = prepare("delay_reports")
    runWith(ReprocessPrepare, """{"domain": "delay_reports"}""") // a retry starts again
    spark.sql(
      s"DELETE FROM lake.silver.delay_report.branch_${context().args.branch} WHERE service_date = '$Day'"
    )
    val result = compare("delay_reports", Seq(Day))
    result.details("problems").get(0).asText should startWith(
      s"silver.delay_report on $Day: 0 rows instead of"
    )
    compare("delay_reports", Seq(Day), maxLoss = 100).details("problems").size shouldBe 0

    damage(Tables.DelayReport, "service_date = '2026-03-27'") // somebody writes in the meantime
    val moved = the[IllegalStateException] thrownBy finish("delay_reports", before)
    moved.getMessage should include("silver.delay_report has changed in the meantime")
    val meantime = content("silver.delay_report")

    // --- An undo has to be refused for the same reason
    val again = prepare("delay_reports")
    rebuild("delay_reports", Seq("2026-03-27"))
    val published = finish("delay_reports", again)
    content("silver.delay_report") should not be meantime
    damage(Tables.DelayReport, s"service_date = '$Day'")
    the[IllegalStateException] thrownBy undo("delay_reports", published) should have message
      "silver.delay_report has been written since: reprocess the days again instead"
  }

  test("a domain that does not exist is an error") {
    an[IllegalArgumentException] should be thrownBy prepare("moon")
    an[IllegalArgumentException] should be thrownBy rebuild("moon", Seq(Day))
  }
}
