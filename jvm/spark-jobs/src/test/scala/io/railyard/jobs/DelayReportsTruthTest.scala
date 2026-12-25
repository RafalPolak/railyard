package io.railyard.jobs

import io.railyard.jobs.SimulatedFeeds.{Clean, Harsh}

/** Delay reports from files to silver, compared with who was really to blame. */
class DelayReportsTruthTest extends JobSuite {

  import spark.implicits._

  private def latest: Map[(String, Int, Int), (Int, String, String)] = table("silver.delay_report")
    .where("is_latest")
    .select("train_uid", "location_id", "cause_seq", "minutes", "cause_code", "responsible_party")
    .as[(String, Int, Int, Int, String, String)]
    .collect()
    .map(row => (row._1, row._2, row._3) -> ((row._4, row._5, row._6)))
    .toMap

  private val trueDelays = Clean
    .truth("delay_incidents.csv")
    .filter(_("seconds").toInt >= 180)
    .map { row =>
      (row("train_uid"), row("location_id").toInt, row("cause_seq").toInt) ->
        ((Math.round(row("seconds").toInt / 60.0).toInt, row("cause_code"), row("responsible_party")))
    }
    .toMap

  test("after all corrections the latest delay reports are the truth") {
    ingest(Harsh, "delay_reports", Harsh.of("delay_reports"))
    latest shouldBe trueDelays
    val atOnce = content("silver.delay_report")
    table("silver.delay_report").where("NOT is_latest").count() should be > 5L
    beforeEach()
    Harsh.of("delay_reports").reverse.grouped(5).foreach(ingest(Harsh, "delay_reports", _))
    content("silver.delay_report") shouldBe atOnce
  }
}
