package io.railyard.jobs

import java.nio.file.Files
import java.time.{Instant, LocalDate}

import com.fasterxml.jackson.databind.ObjectMapper
import io.railyard.spark.JobResult

class WeatherSilverTest extends JobSuite {

  import spark.implicits._

  private val directory = Files.createTempDirectory("weather")

  private def answer(temperature: String, hours: String*): String = {
    def times(value: String) = hours.map(_ => value).mkString("[", ",", "]")
    s"""{"latitude": 52.4, "utc_offset_seconds": 0, "hourly": {"time": ${hours.mkString(
        "[\"",
        "\",\"",
        "\"]"
      )},
       "temperature_2m": ${times(temperature)}, "precipitation": ${times("0.4")}, "snowfall": ${times(
        "null"
      )},
       "wind_speed_10m": ${times("12.5")}}}"""
  }

  private var last: JobResult = _

  private def load(answers: (Int, String)*): Seq[LocalDate] = {
    val files = answers.map { case (location, text) =>
      s"""{"location_id": $location, "uri": "${write(directory, s"$location.json", text)}"}"""
    }
    val work = write(directory, "work.json", s"""{"files": [${files.mkString(",")}]}""")
    last = run(WeatherSilver, "work" -> work)
    last.affectedDates
  }

  private def temperatures: Map[(Int, Instant), Double] = table("silver.weather_hourly")
    .select("location_id", "hour_utc", "temperature_c")
    .as[(Int, Instant, Double)]
    .collect()
    .map(row => (row._1, row._2) -> row._3)
    .toMap

  test("each hour of each location is one row, and loading it again replaces it") {
    load(
      1 -> answer("3.4", "2026-03-29T00:00", "2026-03-29T01:00"),
      2 -> answer("-1.0", "2026-03-29T00:00")
    ) shouldBe
      Seq(LocalDate.parse("2026-03-29"))
    val (midnight, one) = (Instant.parse("2026-03-29T00:00:00Z"), Instant.parse("2026-03-29T01:00:00Z"))
    temperatures shouldBe Map((1, midnight) -> 3.4, (1, one) -> 3.4, (2, midnight) -> -1.0)
    load(1 -> answer("5.0", "2026-03-29T01:00"))
    temperatures shouldBe Map((1, midnight) -> 3.4, (1, one) -> 5.0, (2, midnight) -> -1.0)
    table("silver.weather_hourly").where("snowfall_cm IS NULL").count() shouldBe 3
  }

  test("the job checks what it has loaded") {
    load(1 -> answer("3.4", "2026-03-29T00:00"))
    last.checks.map(check => (check.check, check.passed)) shouldBe
      Seq(("hour_is_unique", true), ("temperature_is_known", true), ("temperature_is_plausible", true))
    load(1 -> answer("99", "2026-03-29T00:00"))
    last.checks.filterNot(_.passed).map(_.check) shouldBe Seq("temperature_is_plausible")
    last.exitCode shouldBe 0
  }

  test("an answer in local time or with holes is refused") {
    def parse(text: String) = WeatherSilver.parse(1, new ObjectMapper().readTree(text))
    val good = answer("3.4", "2026-03-29T00:00")
    parse(good) should have size 1
    (the[IllegalArgumentException] thrownBy parse(
      good.replace("\"utc_offset_seconds\": 0", "\"utc_offset_seconds\": 7200")
    )).getMessage should include("not in UTC")
    (the[IllegalArgumentException] thrownBy parse(
      good.replace("[0.4]", "[0.4, 0.5]")
    )).getMessage should include("2 values for 1 hours")
  }
}
