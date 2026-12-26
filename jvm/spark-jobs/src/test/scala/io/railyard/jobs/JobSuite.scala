package io.railyard.jobs

import com.fasterxml.jackson.databind.ObjectMapper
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
        .map(row => (row("location_id").toInt, row("timezone"), row("kind"), true))
        .toDF("location_id", "timezone", "kind", "active"),
      "ref.location_xref" -> feeds
        .reference("location_xref")
        .map(row => (row("code_system"), row("code"), row("location_id").toInt, true))
        .toDF("code_system", "code", "location_id", "active"),
      "ref.delay_codes" -> feeds
        .reference("delay_codes")
        .map(row => (row("cause_code"), true))
        .toDF("cause_code", "active"),
      "ref.wagon_types" -> feeds
        .reference("wagon_types")
        .map(row => (row("type_code"), true))
        .toDF("type_code", "active"),
      "ref.railway_undertakings" -> feeds
        .reference("railway_undertakings")
        .map(row => (row("ru_code"), true))
        .toDF("ru_code", "active")
    )
  }

  override protected def reference: Map[String, DataFrame] = referenceTables

  protected def run(job: SparkJob, params: (String, String)*): JobResult = job.run(context(params: _*))

  /** For parameters that are not just text. */
  protected def runWith(job: SparkJob, params: String): JobResult = {
    val some = context()
    job.run(some.copy(args = some.args.copy(params = new ObjectMapper().readTree(params))))
  }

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
