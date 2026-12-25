package io.railyard.jobs

import java.time.{Instant, LocalDate, LocalDateTime}

class TimetableStateTest extends JobSuite {

  import spark.implicits._

  private val monday = LocalDate.of(2026, 3, 23)

  /** A record of a file that was extracted at 18:00 on a day, counted from Monday. */
  private def record(
      day: Int,
      transaction: String,
      stp: String,
      uid: String = "R1",
      from: Int = -100,
      to: Int = 100,
      days: String = "1111111",
      train: String = "60100",
      full: Boolean = false,
      offset: Long = 2
  ): TimetableRow = TimetableRow(
    "sftp_infra_manager",
    s"file-$day",
    offset,
    Instant.EPOCH,
    "1.0",
    LocalDateTime.of(monday.plusDays(day.toLong), java.time.LocalTime.of(18, 0)),
    s"TT$day",
    full,
    transaction,
    uid,
    monday.plusDays(from.toLong),
    monday.plusDays(to.toLong),
    days,
    train,
    stp,
    Some("RA"),
    Seq(StopRow("PRTHVN", None, Some(36000), None), StopRow("NRTHGTY", Some(39600), None, None))
  )

  private val permanent = record(-3, "NEW", "PERMANENT", full = true)

  /** Schedule and kind of what runs on the days of the week that starts on Monday. */
  private def week(records: TimetableRow*): Seq[(Int, String, String)] = {
    val dates = (0 until 7).map(day => monday.plusDays(day.toLong)).toDF("service_date")
    TimetableState
      .effective(TimetableState.on(dates, records.toDF()))
      .select($"service_date", $"train_number", $"stp")
      .as[(LocalDate, String, String)]
      .collect()
      .map(row => (monday.until(row._1).getDays, row._2, row._3))
      .sorted
      .toSeq
  }

  private def daily(except: Int*) = (0 until 7).filterNot(except.contains).map((_, "60100", "PERMANENT"))

  test("a permanent schedule runs on its days, within its period") {
    week(permanent) shouldBe daily()
    week(permanent.copy(days_run = "1111100")) shouldBe daily(5, 6)
    week(permanent.copy(valid_from = monday.plusDays(2), valid_to = monday.plusDays(4))) shouldBe daily(
      0,
      1,
      5,
      6
    )
  }

  test("a cancellation beats an overlay, which beats the permanent schedule") {
    val overlay = record(-3, "NEW", "OVERLAY", from = 2, to = 3, train = "60199")
    val cancelled = record(-3, "NEW", "CANCELLED", from = 3, to = 3).copy(stops = Nil)
    week(permanent, overlay, cancelled) shouldBe (daily(2, 3) :+ ((2, "60199", "OVERLAY"))).sorted
  }

  test("a new train needs no permanent schedule") {
    week(permanent, record(-1, "NEW", "NEW", uid = "X9", from = 1, to = 1, train = "69000")) shouldBe
      (daily() :+ ((1, "69000", "NEW"))).sorted
  }

  test("changes count from the day after they were published") {
    val overlay = record(-1, "NEW", "OVERLAY", from = 1, to = 5, train = "60199")
    val revised = record(2, "REVISE", "OVERLAY", from = 1, to = 5, train = "60188")
    val withdrawn = record(4, "DELETE", "OVERLAY", from = 1, to = 5).copy(stops = Nil)
    week(permanent, withdrawn, revised, overlay) shouldBe (daily(1, 2, 3, 4) ++
      Seq(
        (1, "60199", "OVERLAY"),
        (2, "60199", "OVERLAY"),
        (3, "60188", "OVERLAY"),
        (4, "60188", "OVERLAY")
      )).sorted
  }

  test("within one file the last word counts") {
    val first = record(-1, "NEW", "OVERLAY", from = 1, to = 1, train = "60191", offset = 10)
    val second = record(-1, "REVISE", "OVERLAY", from = 1, to = 1, train = "60192", offset = 20)
    week(second, permanent, first) should contain((1, "60192", "OVERLAY"))
  }

  test("a full file replaces everything, also what it does not mention") {
    val forgotten = record(-3, "NEW", "PERMANENT", uid = "R2", train = "60200", full = true)
    val nextFull = record(3, "NEW", "PERMANENT", full = true)
    week(permanent, forgotten, nextFull) shouldBe
      (daily() ++ (0 to 3).map((_, "60200", "PERMANENT"))).sorted
  }

  test("before the first full file nothing is known") {
    week(record(-2, "NEW", "OVERLAY", from = 0, to = 6)) shouldBe empty
  }

  test("a train with a stop that nobody knows is refused as a whole") {
    val crosswalk = context().reference.crosswalk(spark)
    val train = ScheduleEffective.Train(
      "sftp",
      "sha",
      7,
      Instant.EPOCH,
      monday,
      "R1",
      "60100",
      Some("RA"),
      "PERMANENT",
      Seq(StopRow("PRTHVN", None, Some(36000), None), StopRow("ATLANTS", Some(39600), None, None))
    )
    val refused = ScheduleEffective.trip(train, crosswalk)
    refused.row shouldBe None
    refused.reject.map(reject => (reject.reason_code, reject.detail, reject._record_offset)) shouldBe
      Some(("UNRESOLVED_LOCATION", "TIPLOC ATLANTS", 7L))
    ScheduleEffective
      .trip(train.copy(stops = train.stops.init), crosswalk)
      .row
      .map(_.stops.size) shouldBe Some(1)
  }
}
