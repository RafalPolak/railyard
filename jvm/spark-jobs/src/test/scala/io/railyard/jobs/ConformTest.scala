package io.railyard.jobs

import java.time.{Instant, LocalDate, LocalDateTime}
import java.util.concurrent.ConcurrentHashMap
import scala.collection.mutable
import scala.jdk.CollectionConverters._

import io.railyard.spark.{Landing, Place}
import org.apache.iceberg.hadoop.HadoopFileIO

/** Files on disk, and a list of who has opened and closed them. */
final class CountedFileIO extends HadoopFileIO {
  override def initialize(properties: java.util.Map[String, String]): Unit = {
    super.initialize(properties)
    CountedFileIO.opened += System.identityHashCode(this)
    ()
  }
  override def close(): Unit = {
    CountedFileIO.closed += System.identityHashCode(this)
    ()
  }
}

object CountedFileIO {
  private def set: mutable.Set[Int] = ConcurrentHashMap.newKeySet[Int]().asScala
  val opened: mutable.Set[Int] = set
  val closed: mutable.Set[Int] = set
}

/** The rules for single reports and small groups of them. */
class ConformTest extends JobSuite {

  import spark.implicits._

  private val crosswalk = Map(
    ("TAF", "XA10010") -> Place(1, "Europe/Warsaw"),
    ("PARTNER_B", "SWK") -> Place(3, "Europe/Vilnius"),
    ("TIPLOC", "NRTHGTY") -> Place(1, "Europe/Warsaw")
  )
  private val noon = Instant.parse("2026-03-27T12:00:00Z")
  private val exact = WagonMovementRow(
    "ftp_partner_a",
    "sha",
    5,
    asOf,
    "1.0",
    "218124712173",
    "ARRIVED",
    "TAF",
    "XA10010",
    Some(noon),
    None,
    Some("60100/2026-03-27"),
    None,
    Some(noon.plusSeconds(300)),
    None
  )

  private def reason(movement: WagonMovementRow): Option[String] =
    WagonEventsSilver.conform(movement, crosswalk).reject.map(_.reason_code)

  private def local(event: String, reported: String): WagonMovementRow = exact.copy(
    _source = "ftp_partner_b",
    code_system = "PARTNER_B",
    location_code = "SWK",
    event_ts = None,
    event_local = Some(LocalDateTime.parse(event)),
    reported_ts = None,
    reported_local = Some(LocalDateTime.parse(reported))
  )

  test("a good report keeps its content and gets our location") {
    WagonEventsSilver.conform(exact, crosswalk).row shouldBe Some(
      WagonReportRow(
        "ftp_partner_a",
        "218124712173",
        "ARRIVED",
        1,
        noon,
        Some("60100/2026-03-27"),
        None,
        noon.plusSeconds(300)
      )
    )
  }

  test("each kind of bad report has its reason") {
    reason(exact) shouldBe None
    reason(exact.copy(wagon_no = "218124712174")) shouldBe Some("INVALID_WAGON_NUMBER")
    reason(exact.copy(location_code = "XA99999")) shouldBe Some("UNRESOLVED_LOCATION")
    reason(exact.copy(reported_ts = Some(noon.plusSeconds(7 * 86400)))) shouldBe None
    reason(exact.copy(reported_ts = Some(noon.plusSeconds(7 * 86400 + 1)))) shouldBe Some(
      "LATE_BEYOND_WINDOW"
    )
    val old = exact.copy(reported_ts = Some(noon.plusSeconds(400 * 86400)))
    WagonEventsSilver.conform(old, crosswalk, ofAnyAge = true).reject shouldBe None
    val reject = WagonEventsSilver.conform(exact.copy(location_code = "XA99999"), crosswalk).reject.get
    (reject._file_sha256, reject._record_offset, reject.detail) shouldBe (("sha", 5L, "TAF XA99999"))
  }

  test("local times are read on the clocks of the location") {
    WagonEventsSilver
      .conform(local("2026-03-29T02:59:59", "2026-03-29T04:05"), crosswalk)
      .row
      .map(r => (r.event_ts, r.reported_ts)) shouldBe
      Some((Instant.parse("2026-03-29T00:59:59Z"), Instant.parse("2026-03-29T01:05:00Z")))
    reason(local("2026-03-29T03:30", "2026-03-29T04:05")) shouldBe Some("NONEXISTENT_LOCAL_TIME")
    // 03:30 comes twice in October. The first one is meant, as for departures
    WagonEventsSilver
      .conform(local("2026-10-25T03:30", "2026-10-25T04:05"), crosswalk)
      .row
      .map(_.event_ts) shouldBe
      Some(Instant.parse("2026-10-25T00:30:00Z"))
  }

  // --- Which report survives ------------------------------------------------------------------

  private def report(source: String, at: String, wagon: String = "218124712173"): WagonReportRow =
    WagonReportRow(source, wagon, "ARRIVED", 1, Instant.parse(at), None, None, Instant.parse(at))

  private def survivors(reports: WagonReportRow*): Seq[(String, String, Long)] =
    WagonEventsSilver
      .survivors(reports.toDF())
      .select($"source", $"event_ts", $"reporters")
      .as[(String, Instant, Long)]
      .collect()
      .map(row => (row._1, row._2.toString, row._3))
      .sortBy(_._2)
      .toSeq

  private val (trusted, other) = ("ftp_partner_a", "ftp_partner_b")

  test("within two minutes the more trusted partner is believed, whoever was first") {
    survivors(report(other, "2026-03-27T12:00:00Z"), report(trusted, "2026-03-27T12:02:00Z")) shouldBe
      Seq((trusted, "2026-03-27T12:02:00Z", 2L))
    survivors(report(trusted, "2026-03-27T12:00:00Z"), report(other, "2026-03-27T12:01:30Z")) shouldBe
      Seq((trusted, "2026-03-27T12:00:00Z", 2L))
  }

  test("further apart they are two events") {
    survivors(
      report(other, "2026-03-27T12:00:00Z"),
      report(trusted, "2026-03-27T12:02:01Z")
    ) should have size 2
    survivors(
      report(trusted, "2026-03-27T12:00:00Z"),
      report(trusted, "2026-03-27T12:00:00Z", wagon = "another")
    ) should have size 2
  }

  test("a partner that nobody has ranked is believed last") {
    survivors(report("newcomer", "2026-03-27T12:00:00Z"), report(other, "2026-03-27T12:01:00Z")).map(
      _._1
    ) shouldBe Seq(other)
  }

  test("a report close to midnight affects both days") {
    def days(at: String): Set[LocalDate] =
      WagonEventsSilver.affectedDates(Seq(report(trusted, at)).toDF()).as[LocalDate].collect().toSet
    days("2026-03-27T23:58:30Z") shouldBe Set(LocalDate.parse("2026-03-27"), LocalDate.parse("2026-03-28"))
    days("2026-03-28T00:01:00Z") shouldBe Set(LocalDate.parse("2026-03-27"), LocalDate.parse("2026-03-28"))
    days("2026-03-28T00:03:00Z") shouldBe Set(LocalDate.parse("2026-03-28"))
  }

  // --- Delay reports --------------------------------------------------------------------------

  private val statement = DelayReportRow(
    "sftp_infra_manager",
    "sha",
    2,
    asOf,
    "1.0",
    "60100/2026-03-27",
    LocalDate.parse("2026-03-27"),
    "NRTHGTY",
    1,
    1,
    17,
    "61",
    "ROLLING_STOCK",
    "RU",
    noon
  )

  test("a delay at a place that nobody knows is refused") {
    val refused = DelayReportsSilver.conform(statement.copy(tiploc = "ATLANTS"), crosswalk)
    refused.reject.map(_.reason_code) shouldBe Some("UNRESOLVED_LOCATION")
  }

  test("each version is valid until the next one") {
    def fact(version: Int, cause: String, at: Instant): DelayFactRow =
      DelayReportsSilver
        .conform(statement.copy(version = version, cause_code = cause, recorded_at = at), crosswalk)
        .row
        .get
    val (first, second, third) =
      (fact(1, "61", noon), fact(2, "21", noon.plusSeconds(60)), fact(3, "12", noon.plusSeconds(120)))
    val rows = DelayReportsSilver
      .versions(Seq(third, first, second, first).toDF())
      .orderBy("version")
      .select("cause_code", "superseded_at", "is_latest")
      .as[(String, Option[Instant], Boolean)]
      .collect()
      .toSeq
    rows shouldBe Seq(
      ("61", Some(noon.plusSeconds(60)), false),
      ("21", Some(noon.plusSeconds(120)), false),
      ("12", None, true)
    )
  }

  // --- Jobs -----------------------------------------------------------------------------------

  test("a run whose reports are all refused changes nothing") {
    val feeds = SimulatedFeeds.Clean
    val work = feeds.workList(feeds.of("wagon_events").take(1))
    val bad = exact.copy(_file_sha256 = feeds.of("wagon_events").head.sha256, wagon_no = "1")
    Tables.WagonEvents.records.insertNew(Seq(bad).toDF(), Tables.RecordKey)
    val result = run(WagonEventsSilver, "work" -> work)
    (result.rowsOut, result.rowsRejected, result.affectedDates) shouldBe ((0L, 1L, Nil))
    val unknown = statement.copy(_file_sha256 = bad._file_sha256, tiploc = "ATLANTS")
    Tables.DelayReports.records.insertNew(Seq(unknown).toDF(), Tables.RecordKey)
    run(DelayReportsSilver, "work" -> work).affectedDates shouldBe Nil
  }

  test("a line that cannot be read ends in the rejects, with everything needed to find it") {
    val directory = java.nio.file.Files.createTempDirectory("bronze")
    val header =
      "train_number,origin_departure_date,tiploc,cause_seq,version,minutes,cause_code,responsible_party,recorded_at"
    val good = "60100,2026-03-28,NRTHGTY,1,1,17,61,RU,2026-03-29T03:00:00Z"
    val bad = "60100,2026-03-28,NRTHGTY,1,1,many,61,RU,2026-03-29T03:00:00Z"
    val uri = write(directory, "delays.csv", s"$header\n$good\n$bad\n")
    val work =
      SimulatedFeeds.Clean.workList(Seq(Landed("delays.csv", "sha", uri, "sftp_infra_manager", "delay_csv")))
    for (_ <- 1 to 2) {
      val result = run(BronzeLoad, "work" -> work, "domain" -> "delay_reports")
      (result.rowsIn, result.rowsOut, result.rowsRejected) shouldBe ((2L, 1L, 1L))
    }
    table("bronze.delay_reports").count() shouldBe 1
    table("bronze.delay_reports_rejects").as[RejectRow].collect().toSeq match {
      case Seq(reject) =>
        (reject._file_sha256, reject._record_offset, reject.stage, reject.reason_code) shouldBe
          (("sha", 3L, "parse", "INVALID_FIELD"))
        reject.detail should include("many")
        reject.raw shouldBe bad
      case rejects => fail(s"expected one reject: $rejects")
    }
  }

  test("every task gives its connection to the landing zone back") {
    val feeds = SimulatedFeeds.Clean
    val some =
      context("work" -> feeds.workList(feeds.of("delay_reports")), "domain" -> "delay_reports")
    val landing = new Landing(classOf[CountedFileIO].getName, Map.empty)
    BronzeLoad.run(some.copy(landing = landing))
    landing.close()
    CountedFileIO.opened.size should be > 1
    CountedFileIO.closed should contain theSameElementsAs CountedFileIO.opened
  }

  test("bronze knows its domains") {
    val work = SimulatedFeeds.Clean.workList(SimulatedFeeds.Clean.files.take(1))
    an[IllegalArgumentException] should be thrownBy run(BronzeLoad, "work" -> work, "domain" -> "weather")
  }

  test("the image offers every job") {
    Main.jobs.map(_.name) shouldBe Seq(
      "bronze-load",
      "timetable-silver",
      "schedule-effective",
      "wagon-events-silver",
      "delay-reports-silver",
      "weather-silver",
      "fleet-extract",
      "fleet-scd2",
      "fleet-reconcile",
      "train-running-stream",
      "train-running-silver",
      "yard-dwell-gold",
      "otp-gold",
      "delay-attribution-gold",
      "consignments-silver",
      "wagon-eta-gold",
      "dq-audit",
      "publish",
      "mart-export",
      "reprocess-prepare",
      "reprocess-replay",
      "reprocess-day",
      "reprocess-compare",
      "reprocess-finish",
      "reprocess-undo",
      "maintain-table",
      "outbound-extract"
    )
  }
}
