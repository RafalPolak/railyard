package io.railyard.jobs

import java.time.Instant

import io.railyard.jobs.SimulatedFeeds.{Clean, Harsh}

/** Timetables from files to silver, compared with the plan of the simulated network. */
class TimetablesTruthTest extends JobSuite {

  import spark.implicits._

  private val scenario = Seq("2026-03-27", "2026-03-28", "2026-03-29")

  private def plannedDepartures: Map[String, Instant] = table("silver.schedule_effective")
    .where($"seq" === 1 && $"service_date".isin(scenario: _*))
    .select("train_uid", "planned_departure_ts")
    .as[(String, Instant)]
    .collect()
    .toMap

  private val trueDepartures =
    Clean.truth("trains.csv").map(row => row("train_uid") -> Instant.parse(row("planned_departure"))).toMap

  test("the effective timetable has exactly the trains that were planned, at the right minute") {
    val results = ingest(Clean, "timetables", Clean.of("timetables"))
    results.map(_.rowsRejected).sum shouldBe 0
    plannedDepartures shouldBe trueDepartures

    val planned = table("silver.schedule_effective")
      .select("train_uid", "seq", "location_id", "planned_arrival_ts", "planned_departure_ts", "is_pass")
      .as[(String, Int, Int, Option[Instant], Option[Instant], Boolean)]
      .collect()
      .map(row => (row._1, row._2) -> row)
      .toMap
    val passings = Clean.truth("train_running.csv").filter(_("event_type") != "CANCELLED")
    passings.size should be > 600
    passings.foreach { row =>
      val stop = planned((row("train_uid"), row("stop_seq").toInt))
      withClue(row) {
        stop._3 shouldBe row("location_id").toInt
        stop._6 shouldBe (row("event_type") == "PASS")
        val time = if (row("event_type") == "ARRIVAL") stop._4 else stop._5
        time shouldBe Some(Instant.parse(row("planned_ts")))
      }
    }
  }

  test("timetable files can come late, in any order and more than once") {
    val files = Harsh.of("timetables")
    ingest(Harsh, "timetables", files)
    val atOnce = content("silver.schedule_effective")
    val schedule = content("silver.schedule")
    plannedDepartures shouldBe trueDepartures
    beforeEach()
    files.reverse.grouped(2).foreach(ingest(Harsh, "timetables", _))
    ingest(Harsh, "timetables", files.take(1))
    content("silver.schedule_effective") shouldBe atOnce
    content("silver.schedule") shouldBe schedule
    table("silver.schedule_stop").count() should be > 150L
  }
}
