package io.railyard.jobs

import io.railyard.spark.{JobResult, LakeSuite, SparkJob}
import org.apache.spark.sql.DataFrame

/** Jobs with the reference data that ry02 would have loaded. */
trait JobSuite extends LakeSuite {

  import spark.implicits._

  private lazy val referenceTables: Map[String, DataFrame] = {
    val feeds = SimulatedFeeds.Clean
    Map(
      "ref.locations" -> feeds
        .reference("locations")
        .map(row => (row("location_id").toInt, row("timezone"), true))
        .toDF("location_id", "timezone", "active"),
      "ref.location_xref" -> feeds
        .reference("location_xref")
        .map(row => (row("code_system"), row("code"), row("location_id").toInt, true))
        .toDF("code_system", "code", "location_id", "active"),
      "ref.delay_codes" -> feeds
        .reference("delay_codes")
        .map(row => (row("cause_code"), true))
        .toDF("cause_code", "active")
    )
  }

  override protected def reference: Map[String, DataFrame] = referenceTables

  protected def run(job: SparkJob, params: (String, String)*): JobResult = job.run(context(params: _*))

  /** From files to silver, as ry06 to ry08 do it. */
  protected def ingest(
      feeds: SimulatedFeeds,
      domain: String,
      files: Seq[Landed]
  ): Seq[JobResult] = {
    val work = feeds.workList(files)
    val silver = domain match {
      case "timetables"    => Seq(TimetableSilver, ScheduleEffective)
      case "wagon_events"  => Seq(WagonEventsSilver)
      case "delay_reports" => Seq(DelayReportsSilver)
    }
    run(BronzeLoad, "work" -> work, "domain" -> domain) +: silver.map(run(_, "work" -> work))
  }
}
