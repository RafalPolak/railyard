package io.railyard.jobs

import java.time.Instant

import io.railyard.jobs.SimulatedFeeds.Clean
import io.railyard.spark.NoNewData

class YardGoldTest extends YardGoldSuite {

  import spark.implicits._

  test("without faults every number is right") {
    ingest(Clean, "wagon_events", Clean.of("wagon_events"))
    val built = runWith(YardGold, affected)
    built.affectedDates.map(_.toString) shouldBe dates
    audit().checks.filterNot(_.passed) shouldBe empty
    table("gold.yard_dwell_daily").count() shouldBe 0 // not published yet
    publish().rowsOut shouldBe 2

    val found = numbers
    found.keySet shouldBe (for (yard <- Seq(1, 2, 3); date <- dates) yield (yard, date)).toSet
    found.foreach { case ((yard, date), (in, out, before, after, p50, p90)) =>
      withClue(s"yard $yard on $date: ") {
        val expected = trueNumbers(yard, date)
        (in, out, before, after) shouldBe ((expected._1, expected._2, expected._3, expected._4))
        p50.zip(expected._5).foreach { case (a, b) => a shouldBe b +- 0.0001 }
        p90.zip(expected._6).foreach { case (a, b) => a shouldBe b +- 0.0001 }
        p50.isDefined shouldBe expected._5.isDefined
      }
    }
    table("gold.yard_dwell_daily").selectExpr("sum(inferred)").as[Long].head() shouldBe 0
    val badOrders = Clean.truth("wagon_events.csv").count(_("event_type") == "BAD_ORDERED")
    table("gold.yard_dwell_daily").selectExpr("sum(bad_orders)").as[Long].head() shouldBe badOrders
    // The hump of Northgate Yard sorts 120 wagons an hour, the others fewer
    table("gold.yard_dwell_daily").selectExpr("max(peak_humped_per_hour)").as[Long].head() should be <= 121L

    // Doing it again, or only for the last day, changes nothing
    val once = content("gold.yard_dwell_daily") ++ content("gold.yard_track_occupancy_hourly")
    runWith(YardGold, """{"affected_dates": ["2026-03-29"]}""")
    publish()
    content("gold.yard_dwell_daily") ++ content("gold.yard_track_occupancy_hourly") shouldBe once
    publish().rowsOut shouldBe 0 // a retry of a publication that has worked
  }

  // --- Single wagons --------------------------------------------------------------------------

  private def event(kind: String, at: String, place: Int = 1, track: Option[Int] = None): WagonEventRow = {
    val time = Instant.parse(s"2026-03-27T$at:00Z")
    WagonEventRow("1", kind, place, time, None, track, time, "ftp_partner_a", 1)
  }

  /** Arrival, departure, and which of the two nobody has reported. */
  private def visits(events: WagonEventRow*): Seq[(String, String, Boolean, Boolean)] =
    YardGold
      .visitsOf(events.toDF(), Seq(1, 2).toDF("location_id"))
      .orderBy("arrived_at")
      .selectExpr(
        "date_format(arrived_at, 'HH:mm') AS _1",
        "coalesce(date_format(departed_at, 'HH:mm'), '') AS _2",
        "arrival_inferred AS _3",
        "departure_inferred AS _4"
      )
      .as[(String, String, Boolean, Boolean)]
      .collect()
      .toSeq

  test("a visit lasts from arrival to departure, and a wagon can come back") {
    visits(
      event("ARRIVED", "08:00"),
      event("HUMPED", "09:00"),
      event("DEPARTED", "12:00"),
      event("ARRIVED", "20:00")
    ) shouldBe
      Seq(("08:00", "12:00", false, false), ("20:00", "", false, false))
  }

  test("a lost arrival is replaced by the first sign of the wagon") {
    visits(event("INSPECTED", "08:45"), event("DEPARTED", "12:00")) shouldBe Seq(
      ("08:45", "12:00", true, false)
    )
    visits(event("DEPARTED", "08:00"), event("INSPECTED", "20:45")) shouldBe
      Seq(("08:00", "08:00", true, false), ("20:45", "", true, false))
  }

  test("a lost departure is noticed as soon as the wagon is seen elsewhere") {
    visits(event("ARRIVED", "08:00"), event("ASSEMBLED", "11:30")) shouldBe Seq(("08:00", "", false, false))
    visits(
      event("ARRIVED", "08:00"),
      event("ASSEMBLED", "11:30"),
      event("ARRIVED", "15:00", place = 2)
    ) shouldBe
      Seq(("08:00", "11:30", false, true), ("15:00", "", false, false))
    visits(event("ARRIVED", "08:00"), event("ARRIVED", "15:00")) shouldBe
      Seq(("08:00", "08:00", false, true), ("15:00", "", false, false))
  }

  test("terminals are not yards") {
    visits(event("RELEASED", "08:00", place = 9)) shouldBe empty
  }

  test("a track counts its wagons by the part of the hour that they are there") {
    val events = Seq(event("CLASSIFIED", "08:30", track = Some(7)), event("ASSEMBLED", "10:15")).toDF()
    val visit = YardGold.visitsOf(events, Seq(1).toDF("location_id"))
    YardGold
      .occupancy(visit, events)
      .orderBy("hour_utc")
      .selectExpr("hour(hour_utc)", "wagons_avg", "wagons_in")
      .as[(Int, Double, Long)]
      .collect()
      .toSeq shouldBe Seq((8, 0.5, 1L), (9, 1.0, 0L), (10, 0.25, 0L))
  }

  test("a clock that is wrong by years does not create years of empty days") {
    val wrong =
      event("ARRIVED", "09:00").copy(wagon_no = "2", event_ts = Instant.parse("2062-03-27T09:00:00Z"))
    Tables.WagonEvent.insertNew(Seq(event("ARRIVED", "08:00"), wrong).toDF(), Seq("wagon_no"))
    val built = runWith(YardGold, """{"affected_dates": ["2026-03-27", "2062-03-27"]}""")
    built.affectedDates.map(_.toString) shouldBe Seq("2026-03-27")
    built.rowsIn shouldBe 1
  }

  test("days without any events are no work") {
    an[NoNewData] should be thrownBy runWith(YardGold, affected)
    an[NoNewData] should be thrownBy runWith(YardGold, "{}")
  }
}
