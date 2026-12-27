package io.railyard.jobs

import scala.collection.mutable

import com.fasterxml.jackson.databind.ObjectMapper
import io.railyard.spark.{JobContext, JobResult, LakeSuite, NoNewData, SparkJob}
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

  protected def run(job: SparkJob, params: (String, String)*): JobResult = attempt(job, context(params: _*))

  /** For parameters that are not just text. */
  protected def runWith(job: SparkJob, params: String): JobResult = {
    val some = context()
    attempt(job, some.copy(args = some.args.copy(params = new ObjectMapper().readTree(params))))
  }

  private val repeated = mutable.Set.empty[String]

  /** Airflow repeats whatever has failed, also when only the answer got lost. So the first time that a suite
    * uses a job, it runs twice, and the second time must not change a single row.
    */
  protected def attempt(job: SparkJob, context: JobContext): JobResult = {
    val result = job.run(context)
    if (repeated.add(job.name)) {
      val once = lake()
      try job.run(context)
      catch { case _: NoNewData => }
      val again = lake()
      withClue(s"${job.name} has run twice. ") {
        again.keySet shouldBe once.keySet
        once.foreach { case (table, rows) => withClue(s"$table: ")(again(table) shouldBe rows) }
      }
    }
    result
  }

  /** All rows of all tables, and of all drafts that are not published yet. */
  private def lake(): Map[String, Seq[String]] =
    (for {
      namespace <- Seq("bronze", "silver", "gold")
      if spark.catalog.databaseExists(s"lake.$namespace")
      table <- spark.catalog
        .listTables(s"lake.$namespace")
        .collect()
        .toSeq
        .map(found => s"$namespace.${found.name}")
      branch <- spark.table(s"lake.$table.refs").where("type = 'BRANCH'").select("name").as[String].collect()
    } yield s"$table@$branch" ->
      spark
        .sql(s"SELECT * FROM lake.$table VERSION AS OF '$branch'")
        .collect()
        .map(_.toString)
        .sorted
        .toSeq).toMap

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
