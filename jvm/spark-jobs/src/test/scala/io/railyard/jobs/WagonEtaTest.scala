package io.railyard.jobs

import java.time.{Duration, Instant}

import io.railyard.jobs.SimulatedFeeds.Clean

/** Compared with what happened afterwards. */
class WagonEtaTest extends WagonEtaSuite {

  import spark.implicits._

  test("a forecast is close to what happens, and the same when it is made again") {
    loadSilver(Clean)
    loadConsignments()
    val known = Instant.now()
    val made = forecast(Noon, known)
    publish()

    // --- Everybody who is on the way has a forecast, and nobody else
    val noon = Instant.parse(Noon)
    val journeys =
      Clean.truth("consignments.csv").filter(row => Instant.parse(row("released_at")).isBefore(noon))
    val open =
      journeys.filter(row => row("arrived_at").isEmpty || Instant.parse(row("arrived_at")).isAfter(noon))
    val eta =
      table("gold.wagon_eta").select("wagon_no", "eta_ts").as[(String, Option[Instant])].collect().toMap
    // Partners report with a delay of minutes, so a few arrivals are not known yet.
    (eta.keySet -- open.map(_("wagon_no"))).size should be <= 15
    (open.map(_("wagon_no")).toSet -- eta.keySet) shouldBe empty
    eta.values.count(_.isEmpty) shouldBe 0

    // --- How far off?
    val arrived = open.filter(_("arrived_at").nonEmpty)
    val errors = arrived.map { row =>
      Duration.between(Instant.parse(row("arrived_at")), eta(row("wagon_no")).get).toMinutes.abs
    }.sorted
    val within = (minutes: Long) => errors.count(_ <= minutes).toDouble / errors.size
    errors.size should be > 300
    errors(errors.size / 2) should be <= 15L
    // The rest: a train that was cancelled later that day, and trains that waited for late wagons. Nobody could know that.
    within(60) should be >= 0.8

    // --- Next week, when the lake knows how it went
    val before = content("gold.wagon_eta")
    Tables.TrainPassing.replaceWhere(
      table("silver.train_running").where("event_type = 'CANCELLED'"),
      $"service_date" > "2026-03-20"
    )
    Tables.WagonEvent.replaceWhere(table("silver.wagon_event").where("false"), $"event_ts" > "2026-03-20")
    val again = forecast(Noon, known)
    publish()
    content("gold.wagon_eta") shouldBe before
    again.details("snapshots") shouldBe made.details("snapshots")

    // --- What it knows matters: without a single event all wagons are where they were handed over
    forecast(Noon, Instant.now())
    publish()
    content("gold.wagon_eta") should not be before
  }
}
