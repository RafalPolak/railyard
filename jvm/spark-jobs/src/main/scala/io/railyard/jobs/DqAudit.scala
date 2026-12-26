package io.railyard.jobs

import scala.jdk.CollectionConverters._

import io.railyard.spark.{CheckResult, DataQuality, JobContext, JobResult, LakeConfig, Lineage, SparkJob}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** Checks what the jobs before it have written. A blocking failure stops the run (exit code 20).
  *
  * Parameters: `datasets`, `work`, and optionally `affected_dates` to look only at the days that changed. For
  * a bronze table the question is how many records of this run were rejected, at whatever stage.
  */
object DqAudit extends SparkJob {

  override val name = "dq-audit"

  /** The column that says to which day a row belongs. */
  private[jobs] val DateColumn: Map[String, String] = Map(
    Tables.ScheduleEffective.name -> "service_date",
    Tables.WagonEvent.name -> "event_ts",
    Tables.DelayReport.name -> "service_date",
    Tables.TrainPassing.name -> "service_date"
  ) ++ GoldTables.DayOf

  private val Bronze = Seq(Tables.Timetables, Tables.WagonEvents, Tables.DelayReports)

  override def run(context: JobContext): JobResult = {
    val results =
      context.args.params.required("datasets").elements().asScala.map(_.asText).toSeq.flatMap { dataset =>
        val rows = Bronze.find(_.records.name == dataset) match {
          case Some(tables) => recordsOfThisRun(context, tables)
          case None         => changedDays(context, dataset)
        }
        DataQuality.evaluate(dataset, rows.persist(), DataQuality.rules(dataset), lookup(context))
      }
    save(context, results)
    JobResult(rowsIn = results.size.toLong, rowsOut = results.count(_.passed).toLong, checks = results)
  }

  private def recordsOfThisRun(context: JobContext, tables: Tables.BronzeTables): DataFrame = {
    val files = context.landing.workList(context.args.required("work")).map(_.sha256)
    val key = Tables.RecordKey.map(col)
    val rejects = RunFiles.of(tables.rejects.read(context.spark), files).select(key: _*).distinct()
    val parsed = RunFiles.of(tables.records.read(context.spark), files).select(key: _*)
    parsed
      .join(rejects.withColumn("rejected", lit(true)), Tables.RecordKey, "full_outer")
      .withColumn("rejected", coalesce(col("rejected"), lit(false)))
  }

  private def changedDays(context: JobContext, dataset: String): DataFrame = {
    // Gold is audited before anybody can see it: on the branch of this run.
    val rows = Tables.Gold.find(_.name == dataset) match {
      case Some(gold) => gold.readDraft(context.spark, context.args.branch)
      case None       =>
        Lineage.reads(LakeConfig.Catalog, dataset)
        context.spark.table(s"${LakeConfig.Catalog}.$dataset")
    }
    val days = context.args.params.path("affected_dates").elements().asScala.map(_.asText).toSeq
    if (days.isEmpty) rows else rows.where(to_date(col(DateColumn(dataset))).isin(days: _*))
  }

  private def lookup(context: JobContext)(table: String): DataFrame =
    context.reference.table(context.spark, table).where("active")

  private def save(context: JobContext, results: Seq[CheckResult]): Unit = {
    val spark = context.spark
    import spark.implicits._
    val rows = results.map { result =>
      DqResultRow(
        context.args.runId,
        context.args.asOf,
        result.dataset,
        result.check,
        result.severity.name,
        result.passed,
        result.observed,
        result.expected
      )
    }
    Tables.DqResults.insertNew(rows.toDF(), Seq("run_id", "dataset", "check_name"))
  }
}
