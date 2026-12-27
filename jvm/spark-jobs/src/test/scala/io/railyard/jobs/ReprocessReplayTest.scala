package io.railyard.jobs

import io.railyard.jobs.SimulatedFeeds.Harsh
import io.railyard.spark.NoNewData

/** From the landed files, and the domains that are not wagon events. */
class ReprocessReplayTest extends ReprocessSuite {

  private def replay(domain: String, days: Seq[String]) =
    runWith(ReprocessReplay, s"""{"domain": "$domain", "dates": ${json(days)}}""")

  test("files are parsed again, and everything built on them is as if nothing had happened") {
    loadSilver(Harsh)
    // What came too late for the daily run joins in the first time (ReprocessTest). From then on nothing changes.
    val first = prepare("wagon_events")
    rebuild("wagon_events", allDays)
    finish("wagon_events", first)
    val silver =
      Seq("silver.wagon_event", "silver.delay_report", "silver.schedule_effective", "silver.train_running")
    val good = silver.map(name => name -> content(name)).toMap
    val records = table("bronze.wagon_events").drop("_ingested_at").collect().map(_.toString).sorted.toSeq
    def rejects = table("bronze.wagon_events_rejects")
      .select("_file_sha256", "_record_offset", "stage", "reason_code")
      .collect()
      .map(_.toString)
      .sorted
      .toSeq
    val refused = rejects
    refused should not be empty
    // A record that was wrongly refused, by a rule that has been repaired since
    val healed = table("bronze.wagon_events")
      .where("event_type = 'DEPARTED'")
      .select("_source", "_file_sha256", "_record_offset", "_ingested_at")
      .limit(1)
    healed
      .selectExpr(
        "*",
        "'wagon-events-silver' AS stage",
        "'OLD_RULE' AS reason_code",
        "'' AS detail",
        "'' AS raw"
      )
      .writeTo("lake.bronze.wagon_events_rejects")
      .append()

    // An old parser has misread a column in some of the files.
    spark.sql(
      "UPDATE lake.bronze.wagon_events SET event_type = 'INSPECTED' WHERE event_type = 'HUMPED' AND to_date(event_ts) = '2026-03-28'"
    )
    val day = Seq("2026-03-28")
    val before = prepare("wagon_events")
    replay("wagon_events", day).rowsOut should be > 1000L
    rebuild("wagon_events", allDays)
    compare("wagon_events", day).affectedDates shouldBe empty // silver was built before the damage
    finish("wagon_events", before)
    table("bronze.wagon_events").drop("_ingested_at").collect().map(_.toString).sorted.toSeq shouldBe records
    rejects shouldBe refused

    // The other domains: worked out again, nothing changes
    for (domain <- Seq("delay_reports", "timetables", "train_running")) withClue(domain) {
      val snapshots = prepare(domain)
      if (domain != "train_running") replay(domain, day)
      rebuild(domain, Seq("2026-03-28", "2026-03-29"))
      val result = compare(domain, Seq("2026-03-28", "2026-03-29"))
      withClue(result.details("changes"))(result.affectedDates shouldBe empty)
      result.rowsOut should be > 0L
      finish(domain, snapshots)
    }
    silver.foreach(name => withClue(name)(content(name) shouldBe good(name)))
  }

  test("no files, or no such days") {
    prepare("train_running")
    an[IllegalArgumentException] should be thrownBy replay("train_running", Seq("2026-03-28"))
    prepare("wagon_events")
    an[NoNewData] should be thrownBy replay("wagon_events", Seq("2020-01-01"))
  }
}
