package io.railyard.jobs

import java.time.{Instant, LocalDate}

import com.fasterxml.jackson.databind.node.ObjectNode
import io.railyard.jobs.SimulatedFeeds.Harsh
import io.railyard.spark.JobContext

/** The audit of what the other jobs have written. */
class DqAuditTest extends JobSuite {

  import spark.implicits._

  test("what the jobs write passes their own audit") {
    val audits = Seq(
      ("timetables", "bronze.timetable_records", "silver.schedule_effective"),
      ("wagon_events", "bronze.wagon_events", "silver.wagon_event"),
      ("delay_reports", "bronze.delay_reports", "silver.delay_report")
    )
    audits.foreach { case (domain, bronze, silver) =>
      ingest(Harsh, domain, Harsh.of(domain))
      val job = context("work" -> Harsh.workList(Harsh.of(domain)))
      job.args.params
        .asInstanceOf[ObjectNode]
        .putArray("datasets")
        .add(bronze)
        .add(silver)
      val audit = DqAudit.run(job)
      audit.checks.filterNot(_.passed) shouldBe empty
      audit.rowsIn shouldBe audit.checks.size
    }
    table("audit.dq_results").count() should be > 15L
  }

  private def audit(work: String, dataset: String, dates: String*): JobContext = {
    val job = context("work" -> work)
    val params = job.args.params.asInstanceOf[ObjectNode]
    params.putArray("datasets").add(dataset)
    dates.foreach(params.withArray[com.fasterxml.jackson.databind.node.ArrayNode]("affected_dates").add(_))
    job
  }

  private def event(wagon: String, at: String): WagonEventRow =
    WagonEventRow(wagon, "HUMPED", 1, Instant.parse(at), None, None, Instant.parse(at), "ftp_partner_a", 1)

  test("a blocking failure on a changed day stops the run, one on another day does not") {
    val rows =
      Seq(event("218124712173", "2026-03-27T10:00:00Z"), event("not a wagon", "2026-03-28T10:00:00Z"))
    Tables.WagonEvent.insertNew(rows.toDF(), Seq("wagon_no"))
    val work = Harsh.workList(Harsh.of("wagon_events").take(1))
    DqAudit.run(audit(work, "silver.wagon_event", "2026-03-27")).exitCode shouldBe 0
    val failed = DqAudit.run(audit(work, "silver.wagon_event", "2026-03-27", "2026-03-28"))
    failed.exitCode shouldBe 20
    failed.blockingFailures.map(_.check) shouldBe Seq("wagon_number_has_12_digits")
    // Without dates everything is looked at
    DqAudit.run(audit(work, "silver.wagon_event")).exitCode shouldBe 20
  }

  test("too many rejects are a warning, and only this run's files count") {
    val (mine, other) = (Harsh.of("wagon_events").head, Harsh.of("wagon_events").last)
    val at = Instant.parse("2026-03-27T10:00:00Z")
    def movement(sha: String, offset: Long) = WagonMovementRow(
      "ftp_partner_a",
      sha,
      offset,
      at,
      "1.0",
      "1",
      "HUMPED",
      "TAF",
      "XA10010",
      Some(at),
      None,
      None,
      None,
      Some(at),
      None
    )
    def reject(sha: String, offset: Long, stage: String) =
      RejectRow("ftp_partner_a", sha, offset, at, stage, "X", "x", "x")
    val rows = (1L to 9L).map(movement(mine.sha256, _)) ++ (1L to 90L).map(movement(other.sha256, _))
    Tables.WagonEvents.records.insertNew(rows.toDF(), Tables.RecordKey)
    // One record that did not even parse, and one that parsed but was refused later
    val rejects = Seq(reject(mine.sha256, 10, "parse"), reject(mine.sha256, 9, "wagon-events-silver"))
    Tables.WagonEvents.rejects.insertNew(rejects.toDF(), Tables.RejectKey)
    val result = DqAudit.run(audit(Harsh.workList(Seq(mine)), "bronze.wagon_events"))
    result.checks.map(check => (check.passed, check.observed)) shouldBe Seq((false, "2 of 10 rows"))
    result.exitCode shouldBe 0
    LocalDate.parse("2026-03-30") shouldBe table("audit.dq_results")
      .selectExpr("date(checked_at)")
      .as[LocalDate]
      .head()
  }
}
