package io.railyard.jobs

import java.time.{Duration, LocalDate, ZoneOffset}

import scala.jdk.CollectionConverters._

import com.fasterxml.jackson.databind.node.{JsonNodeFactory, ObjectNode}
import io.railyard.spark._
import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

/** Works out the past again (ry16), after a parser or a rule has changed.
  *
  * Everything happens on the branch of the DAG run (ADR-0016): `prepare` opens it on all tables of a domain,
  * `replay` parses the landed files again, `day` rebuilds the silver rows of one day, `compare` tells what
  * would change, and `finish` either publishes the branches or drops them. `undo` takes a published
  * reprocessing back.
  *
  * The jobs in between are the ones that run every day. They write to the branch because Iceberg redirects a
  * session with `spark.wap.branch` there.
  */
private[jobs] object Reprocess {

  /** The tables that belong together. They are changed together, or not at all.
    *
    * @param files
    *   the bronze tables that landed files are loaded into
    */
  final case class Domain(files: Option[Tables.BronzeTables], rejects: LakeTable, silver: Seq[LakeTable]) {

    /** In the order in which data flows through them. */
    def tables: Seq[LakeTable] = files.map(_.records).toSeq ++ Seq(rejects) ++ silver
  }

  private val Domains: Map[String, Domain] = Map(
    "wagon_events" ->
      Domain(
        Some(Tables.WagonEvents),
        Tables.WagonEvents.rejects,
        Seq(Tables.WagonReport, Tables.WagonEvent)
      ),
    "delay_reports" -> Domain(
      Some(Tables.DelayReports),
      Tables.DelayReports.rejects,
      Seq(Tables.DelayReport)
    ),
    "timetables" -> Domain(Some(Tables.Timetables), Tables.Timetables.rejects, Seq(Tables.ScheduleEffective)),
    // Messages from Kafka never were files, so they cannot be replayed from landing.
    "train_running" -> Domain(None, Tables.TrainRunningRejects, Seq(Tables.TrainPassing))
  )

  /** The one in the parameter `domain`. */
  def domain(context: JobContext): Domain = {
    val name = context.args.required("domain")
    Domains.getOrElse(name, throw new IllegalArgumentException(s"unknown domain $name"))
  }

  /** Everything that `work` reads and writes is on the branch of this run. */
  def onBranch(context: JobContext)(work: => JobResult): JobResult = {
    val key = "spark.wap.branch"
    context.spark.conf.set(key, context.args.branch)
    try work
    finally context.spark.conf.unset(key)
  }

  /** A condition that Iceberg can use to skip files, unlike a cast to a date. */
  def utcDay(column: String, day: LocalDate): Column = {
    val start = day.atStartOfDay(ZoneOffset.UTC).toInstant
    col(column) >= start && col(column) < start.plus(Duration.ofDays(1))
  }

  /** Snapshots by table, as `prepare` and `finish` report them. */
  def snapshots(context: JobContext, parameter: String): Map[String, ObjectNode] =
    context.args.params
      .required(parameter)
      .properties()
      .asScala
      .map(e => e.getKey -> e.getValue.asInstanceOf[ObjectNode])
      .toMap
}

/** Opens a branch on every table of a domain. The result says where they stood. Parameter: `domain`. */
object ReprocessPrepare extends SparkJob {

  override val name = "reprocess-prepare"

  override def run(context: JobContext): JobResult = {
    val tables = Reprocess.domain(context).tables
    val before = JsonNodeFactory.instance.objectNode()
    tables.foreach { table =>
      before.putObject(table.name).put("before", table.current(context.spark).fold("")(_.toString))
      table.openBranch(context.spark, context.args.branch)
    }
    JobResult(rowsIn = tables.size.toLong, rowsOut = tables.size.toLong, details = Map("snapshots" -> before))
  }
}

/** Parses the landed files of some days again and replaces their rows in bronze. Parameters: `domain`,
  * `dates`.
  */
object ReprocessReplay extends SparkJob {

  override val name = "reprocess-replay"

  override def run(context: JobContext): JobResult = Reprocess.onBranch(context) {
    val tables = Reprocess
      .domain(context)
      .files
      .getOrElse(throw new IllegalArgumentException("this domain has no files to replay"))
    val files = landed(context, tables, context.args.dates("dates"))
    if (files.isEmpty) throw new NoNewData("no file has brought anything for these days")
    val hashes = files.map(_.sha256)
    log.info(s"parsing ${files.size} files again, in place of what they have brought before")
    tables.records.deleteAll(context.spark, "_file_sha256", hashes)
    // What the silver jobs have refused is their business: they write it again for the days that they rebuild.
    tables.rejects.deleteAll(context.spark, "_file_sha256", hashes, also = "stage = 'parse'")
    val (rows, rejects) = BronzeLoad.load(context, files, context.args.required("domain"))
    JobResult(rowsIn = rows + rejects, rowsOut = rows, rowsRejected = rejects)
  }

  /** The files that have contributed to these days. The registry knows where they are. */
  private def landed(
      context: JobContext,
      tables: Tables.BronzeTables,
      dates: Seq[LocalDate]
  ): Seq[LandedFile] = {
    val spark = context.spark
    import spark.implicits._
    val about = tables match {
      // Local clocks: a day more on both sides does no harm, a file too few does
      case Tables.WagonEvents  => to_date(coalesce($"event_ts", $"event_local".cast("timestamp")))
      case Tables.DelayReports => $"service_date"
      case _                   => to_date($"extracted_at")
    }
    val around = dates.flatMap(day => Seq(day.minusDays(1), day, day.plusDays(1))).distinct
    val hashes =
      tables.records.read(spark).where(about.isin(around: _*)).select($"_file_sha256".as("sha256")).distinct()
    context.reference
      .table(spark, "ops.file_registry")
      .where("status = 'PARSED'")
      .join(hashes, Seq("sha256"), "left_semi")
      .select("sha256", "landing_uri", "source", "format", "schema_version")
      .as[(String, String, String, String, String)]
      .collect()
      .toSeq
      .sorted
      .map(LandedFile.tupled)
  }
}

/** Rebuilds the silver rows of one day from bronze. Parameters: `domain`, `date`. */
object ReprocessDay extends SparkJob {

  override val name = "reprocess-day"

  override def run(context: JobContext): JobResult = Reprocess.onBranch(context) {
    val day = LocalDate.parse(context.args.required("date"))
    log.info(s"working out $day again on ${context.args.branch}")
    context.args.required("domain") match {
      case "wagon_events"  => WagonEventsSilver.rebuild(context, day)
      case "delay_reports" => DelayReportsSilver.rebuild(context, day)
      case "timetables"    => ScheduleEffective.rebuild(context, Seq(day))
      case "train_running" => TrainRunningSilver.rebuild(context, Seq(day))
      case other           => throw new IllegalArgumentException(s"unknown domain $other")
    }
  }
}

/** What would change, and is it plausible? Parameters: `domain`, `dates`, `max_loss_percent`.
  *
  * Failed checks are part of the result and not a failure: the published data is fine, only the draft is not.
  */
object ReprocessCompare extends SparkJob {

  override val name = "reprocess-compare"

  override def run(context: JobContext): JobResult = {
    val spark = context.spark
    val dates = context.args.dates("dates")
    val maxLoss = context.args.required("max_loss_percent").toDouble
    val (changes, problems) = (JsonNodeFactory.instance.arrayNode(), JsonNodeFactory.instance.arrayNode())
    var (rows, changed) = (0L, Set.empty[LocalDate])

    for (table <- Reprocess.domain(context).silver) {
      val column = DqAudit.DateColumn.getOrElse(table.name, "event_ts")
      val onDates = to_date(col(column)).isin(dates: _*)
      val before = table.read(spark).where(onDates).persist()
      val after = table.readDraft(spark, context.args.branch).where(onDates).persist()
      val counts = perDay(before, column, "before") ++ perDay(after, column, "after") ++
        perDay(after.exceptAll(before), column, "added") ++ perDay(before.exceptAll(after), column, "removed")
      dates.foreach { day =>
        def number(what: String): Long = counts.getOrElse((day, what), 0L)
        rows += number("after")
        if (number("added") + number("removed") > 0) {
          changed += day
          val change = changes.addObject().put("table", table.name).put("day", day.toString)
          Seq("before", "after", "added", "removed").foreach(what => change.put(what, number(what)))
        }
        if (number("after") < number("before") * (1 - maxLoss / 100))
          problems.add(s"${table.name} on $day: ${number("after")} rows instead of ${number("before")}")
      }
      if (DataQuality.hasRules(table.name))
        DataQuality
          .evaluate(
            table.name,
            after,
            DataQuality.rules(table.name),
            context.reference.table(spark, _).where("active")
          )
          .filter(check => !check.passed && check.severity == Severity.Blocking)
          .foreach(check => problems.add(s"${check.dataset} ${check.check}: ${check.observed}"))
      before.unpersist()
      after.unpersist()
    }
    log.info(s"${changes.size} days of tables would change: $changes")
    if (!problems.isEmpty) log.warn(s"not plausible: $problems")
    JobResult(
      rowsIn = rows,
      rowsOut = rows,
      affectedDates = changed.toSeq.sorted,
      details = Map("changes" -> changes, "problems" -> problems)
    )
  }

  private def perDay(rows: DataFrame, column: String, what: String): Map[(LocalDate, String), Long] = {
    val spark = rows.sparkSession
    import spark.implicits._
    rows
      .groupBy(to_date(col(column)))
      .count()
      .as[(LocalDate, Long)]
      .collect()
      .map(row => (row._1, what) -> row._2)
      .toMap
  }
}

/** Publishes the branches, or drops them. Parameters: `domain`, `publish`, and `snapshots` from `prepare`.
  *
  * If somebody else has written to one of the tables in the meantime, nothing is published: our draft does
  * not know about it, so it would undo it.
  */
object ReprocessFinish extends SparkJob {

  override val name = "reprocess-finish"

  override def run(context: JobContext): JobResult = {
    val (spark, branch) = (context.spark, context.args.branch)
    val tables = Reprocess.domain(context).tables
    val snapshots = Reprocess.snapshots(context, "snapshots")
    if (context.args.params.path("publish").asBoolean) {
      // A retry finds some of them published already: these have no branch any more.
      val drafts = tables.filter(_.hasBranch(spark, branch))
      val moved = drafts.filter(table =>
        table.current(spark).fold("")(_.toString) != snapshots(table.name).get("before").asText
      )
      if (moved.nonEmpty)
        throw new IllegalStateException(
          s"${moved.map(_.name).mkString(", ")} has changed in the meantime: start again"
        )
      drafts.foreach(_.publish(spark, branch))
      tables.foreach(table => snapshots(table.name).put("after", table.current(spark).fold("")(_.toString)))
    } else tables.foreach(_.dropBranch(spark, branch))
    val all = JsonNodeFactory.instance.objectNode()
    snapshots.toSeq.sortBy(_._1).foreach { case (table, ids) => all.set[ObjectNode](table, ids) }
    JobResult(tables.size.toLong, tables.size.toLong, details = Map("snapshots" -> all))
  }
}

/** Takes a published reprocessing back. Parameters: `domain`, and `snapshots` as `finish` has reported them.
  */
object ReprocessUndo extends SparkJob {

  override val name = "reprocess-undo"

  override def run(context: JobContext): JobResult = {
    val spark = context.spark
    val snapshots = Reprocess.snapshots(context, "snapshots")
    val steps = Reprocess.domain(context).tables.flatMap { table =>
      val (before, after) =
        (snapshots(table.name).get("before").asText, snapshots(table.name).get("after").asText)
      val current = table.current(spark).fold("")(_.toString)
      if (before == after || current == before || before.isEmpty)
        None // nothing happened, or it is undone already
      else if (current != after)
        throw new IllegalStateException(
          s"${table.name} has been written since: reprocess the days again instead"
        )
      else if (!table.hasSnapshot(spark, before.toLong))
        throw new IllegalStateException(s"the old state of ${table.name} has expired")
      else Some(table -> before.toLong)
    }
    steps.foreach { case (table, before) => table.rollbackTo(spark, before) }
    JobResult(steps.size.toLong, steps.size.toLong)
  }
}

/** Puts rows with the same key in a fixed order and keeps the first, so that a rebuild always chooses the
  * same one.
  */
private[jobs] object FirstOf {

  /** One row per key: the first in this order. */
  def apply(rows: DataFrame, key: Seq[String], order: Column*): DataFrame =
    rows
      .withColumn("copy", row_number().over(Window.partitionBy(key.map(col): _*).orderBy(order: _*)))
      .where(col("copy") === 1)
      .drop("copy")
}
