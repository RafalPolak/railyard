package io.railyard.jobs

import java.time.Instant

import io.railyard.jobs.SimulatedFeeds.Clean
import io.railyard.spark.NoNewData

class WagonEtaNewsTest extends WagonEtaSuite {

  test("only new risks are news") {
    loadSilver(Clean)
    loadConsignments()
    val first = forecast("2026-03-28T09:30:00Z", Instant.now())
    first.details("new_at_risk").size should be > 0
    publish()
    val second = forecast(Noon, Instant.now())
    publish()
    val at = (when: String) =>
      table("gold.wagon_eta").where(s"at_risk AND as_of = '$when'").select("consignment_no", "risk_reason")
    val expected = at(Noon).except(at("2026-03-28T09:30:00Z")).count()
    second.details("new_at_risk").size.toLong shouldBe math.min(50L, expected)
    second.details("new_at_risk").get(0).hasNonNull("wagon_no") shouldBe true
    table("gold.wagon_eta").select("as_of").distinct().count() shouldBe 2
  }

  test("nobody is on the way") {
    an[NoNewData] should be thrownBy forecast(Noon, Instant.now())
  }
}
