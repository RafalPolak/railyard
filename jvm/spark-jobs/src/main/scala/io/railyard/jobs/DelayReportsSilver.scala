package io.railyard.jobs

import java.time.LocalDate

import io.railyard.spark.{JobContext, JobResult, Place, SparkJob}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

/** Who made which train late, with every earlier statement kept: `silver.delay_report`.
  *
  * Companies argue about the blame for days. `is_latest` is what counts today; `recorded_at` and
  * `superseded_at` tell what was believed at any other time, for example when a bill was sent.
  */
object DelayReportsSilver extends SparkJob {

  override val name = "delay-reports-silver"

  private val Key = Seq("train_uid", "location_id", "cause_seq")

  override def run(context: JobContext): JobResult = {
    val spark = context.spark
    import spark.implicits._
    val files = context.landing.workList(context.args.required("work")).map(_.sha256)
    val crosswalk = context.reference.crosswalk(spark)
    val reports = RunFiles.of(Tables.DelayReports.records.read(spark), files).as[DelayReportRow]

    var affected = Seq.empty[LocalDate]
    val (rows, rejects) = Outcome.settle(reports.map(conform(_, crosswalk)), Tables.DelayReports) { facts =>
      affected = facts.select("service_date").distinct().as[LocalDate].collect().toSeq.sorted
      if (affected.nonEmpty) {
        val onDays = $"service_date".isin(affected: _*)
        val known = Tables.DelayReport.read(spark).where(onDays)
        Tables.DelayReport.replaceWhere(versions(known.unionByName(facts.toDF())), onDays)
      }
    }
    JobResult(rowsIn = rows + rejects, rowsOut = rows, rowsRejected = rejects, affectedDates = affected)
  }

  /** One service date from all bronze records (ry16). */
  private[jobs] def rebuild(context: JobContext, day: LocalDate): JobResult = {
    val spark = context.spark
    import spark.implicits._
    val crosswalk = context.reference.crosswalk(spark)
    val onDay = $"service_date" === day
    val reports = Tables.DelayReports.records.read(spark).where(onDay).as[DelayReportRow]
    Rejects.replace(
      reports.flatMap(conform(_, crosswalk).reject.toList),
      reports.toDF(),
      name,
      Tables.DelayReports
    )
    val facts = versions(reports.flatMap(conform(_, crosswalk).row.toList).toDF()).persist()
    Tables.DelayReport.replaceWhere(facts, onDay)
    val result = JobResult(rowsIn = reports.count(), rowsOut = facts.count(), affectedDates = Seq(day))
    facts.unpersist()
    result
  }

  /** The report with our own number for its place, or the reason why it cannot be used. */
  private[jobs] def conform(
      report: DelayReportRow,
      crosswalk: Map[(String, String), Place]
  ): Outcome[DelayFactRow] =
    crosswalk.get(("TIPLOC", report.tiploc)) match {
      case None =>
        val from = Origin(report._source, report._file_sha256, report._record_offset, report._ingested_at)
        Outcome.reject(from, name, "UNRESOLVED_LOCATION", s"TIPLOC ${report.tiploc}", report.toString)
      case Some(place) =>
        Outcome.accept(
          DelayFactRow(
            train_uid = report.train_uid,
            service_date = report.service_date,
            location_id = place.locationId,
            cause_seq = report.cause_seq,
            version = report.version,
            minutes = report.minutes,
            cause_code = report.cause_code,
            cause_group = report.cause_group,
            responsible_party = report.responsible_party,
            recorded_at = report.recorded_at,
            superseded_at = None,
            is_latest = false
          )
        )
    }

  /** Puts the statements about each delay in order. The input may contain some of them twice. */
  private[jobs] def versions(statements: DataFrame): DataFrame = {
    val sameVersion =
      Window.partitionBy((Key :+ "version").map(col): _*).orderBy(col("recorded_at"), col("cause_code"))
    val inOrder = Window.partitionBy(Key.map(col): _*).orderBy("version")
    statements
      .withColumn("copy", row_number().over(sameVersion))
      .where(col("copy") === 1)
      .withColumn("superseded_at", lead("recorded_at", 1).over(inOrder))
      .withColumn("is_latest", col("superseded_at").isNull)
  }
}
