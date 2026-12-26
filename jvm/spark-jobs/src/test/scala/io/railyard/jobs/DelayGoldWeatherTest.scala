package io.railyard.jobs

import java.time.Instant

import io.railyard.sim.model.Scenario

/** On its own, because test classes run side by side and this takes a while. */
class DelayGoldWeatherTest extends DelayGoldSuite {

  import spark.implicits._

  test("delays in the snow are marked") {
    val storm = new SimulatedFeeds("none", "storm")
    loadSilver(storm)
    val window = Scenario.load("storm").weather.get(0)
    val start = Instant.parse("2026-03-26T23:00:00Z")
    val weather = for {
      location <- 1 to 15
      hour <- 0 until 72
    } yield {
      val snows = window.locations.contains(location) && hour >= window.fromHour && hour < window.toHour
      WeatherRow(
        location,
        start.plusSeconds(hour * 3600L),
        Some(0),
        Some(0),
        Some(if (snows) 3.0 else 0.0),
        Some(10)
      )
    }
    Tables.Weather.upsert(weather.toDF(), Seq("location_id", "hour_utc"))
    buildAndPublish()
    val marked =
      table("gold.delay_cause").where("bad_weather").select("location_id").distinct().as[Int].collect().toSet
    marked should not be empty
    marked.foreach(location => window.locations.contains(location) shouldBe true)
    val (snow, all) = table("gold.delay_attribution_daily")
      .selectExpr("sum(bad_weather_minutes)", "sum(minutes)")
      .as[(Double, Double)]
      .head()
    snow should be > all * 0.2
    snow should be < all
  }
}
