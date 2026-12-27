package io.railyard.jobs

import java.time.{Duration, Instant, LocalDate, LocalDateTime, ZoneId, ZoneOffset}

import io.railyard.domain.WagonNumber
import io.railyard.spark.{JobContext, JobResult, Place, SparkJob}
import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

/** Wagon events in one language: `silver.wagon_event`.
  *
  * Two steps. First every report is conformed (check digit, location, UTC) and kept in
  * `silver.wagon_event_report`. Then the days that got new reports are worked out again from all their
  * reports. The result therefore does not depend on which partner was first, how often a file was sent or how
  * late something came.
  */
object WagonEventsSilver extends SparkJob {

  override val name = "wagon-events-silver"

  /** Reports of the same event by different partners differ by up to this much, because clocks do. */
  val Tolerance: Duration = Duration.ofMinutes(2)

  /** Later than this, reports wait for a reprocessing by hand (plan §10.2). Otherwise a partner who sends the
    * files of last year again would make the daily run compute last year again.
    */
  val AllowedLateness: Duration = Duration.ofDays(7)

  /** Whom to believe when two partners report the same event: the one whose times carry an offset. */
  private val Trust = Seq("ftp_partner_a", "ftp_partner_b")

  override def run(context: JobContext): JobResult = {
    val spark = context.spark
    import spark.implicits._
    val files = context.landing.workList(context.args.required("work")).map(_.sha256)
    val crosswalk = context.reference.crosswalk(spark)
    val movements = RunFiles.of(Tables.WagonEvents.records.read(spark), files).as[WagonMovementRow]

    var affected = Seq.empty[LocalDate]
    val (rows, rejects) = Outcome.settle(movements.map(conform(_, crosswalk)), Tables.WagonEvents) {
      reports =>
        Tables.WagonReport.insertNew(reports.toDF(), ReportKey)
        affected = affectedDates(reports.toDF()).as[LocalDate].collect().toSeq.sorted
    }
    if (affected.nonEmpty) {
      // A pair of reports can sit on both sides of midnight, so the neighbours are read too, but not written.
      val neighbourhood = affected.flatMap(day => Seq(day.minusDays(1), day, day.plusDays(1))).distinct
      val reports = Tables.WagonReport.read(spark).where(onDays(neighbourhood))
      Tables.WagonEvent.replaceWhere(survivors(reports).where(onDays(affected)), onDays(affected))
    }
    JobResult(rowsIn = rows + rejects, rowsOut = rows, rowsRejected = rejects, affectedDates = affected)
  }

  /** One day from all bronze records (ry16), also from those that came too late for the daily run: whoever
    * asks for a day by hand wants all of it. The neighbours are read as well, but not written: somebody else
    * may be rebuilding them at the same time.
    */
  private[jobs] def rebuild(context: JobContext, day: LocalDate): JobResult = {
    val spark = context.spark
    import spark.implicits._
    val crosswalk = context.reference.crosswalk(spark)
    // Local clocks are up to a day away from UTC
    val around = to_date(coalesce($"event_ts", $"event_local".cast("timestamp")))
      .between(day.minusDays(2), day.plusDays(2))
    val movements = Tables.WagonEvents.records.read(spark).where(around).as[WagonMovementRow]
    val outcomes = movements.map(conform(_, crosswalk, ofAnyAge = true)).persist()
    // Every record belongs to one day, also if its time is a local one or it is refused. So nobody else judges it too.
    val own = movements.where(to_date(coalesce($"event_ts", $"event_local".cast("timestamp"))) === day)
    val refused = own.flatMap(conform(_, crosswalk, ofAnyAge = true).reject.toList)
    Rejects.replace(refused, own.toDF(), name, Tables.WagonEvents)
    val neighbourhood = Seq(day.minusDays(1), day, day.plusDays(1))
    val reports = FirstOf(
      outcomes.flatMap(_.row.toList).toDF().where(onDays(neighbourhood)),
      ReportKey,
      $"reported_ts",
      $"track"
    )
      .persist()
    val today = onDays(Seq(day))
    Tables.WagonReport.replaceWhere(reports.where(today), today)
    val events = survivors(reports).where(today).persist()
    Tables.WagonEvent.replaceWhere(events, today)
    val result =
      JobResult(rowsIn = reports.where(today).count(), rowsOut = events.count(), affectedDates = Seq(day))
    Seq(outcomes, reports, events).foreach(_.unpersist())
    result
  }

  private val ReportKey = Seq("source", "wagon_no", "event_type", "location_id", "event_ts")

  /** The report in our own words, or the reason why it cannot be used. The wagon number is judged first,
    * because without the wagon the rest is worthless.
    *
    * @param ofAnyAge
    *   whether a report counts however late it came
    */
  private[jobs] def conform(
      movement: WagonMovementRow,
      crosswalk: Map[(String, String), Place],
      ofAnyAge: Boolean = false
  ): Outcome[WagonReportRow] = {
    val from = Origin(movement._source, movement._file_sha256, movement._record_offset, movement._ingested_at)
    def reject(reason: String, detail: String): Outcome[WagonReportRow] =
      Outcome.reject(from, name, reason, detail, movement.toString)

    val number = WagonNumber.validate(movement.wagon_no).errors
    crosswalk.get((movement.code_system, movement.location_code)) match {
      case _ if !number.isEmpty => reject(number.getFirst.reason.name, number.getFirst.detail)
      case None        => reject("UNRESOLVED_LOCATION", s"${movement.code_system} ${movement.location_code}")
      case Some(place) =>
        val event = movement.event_ts.orElse(movement.event_local.flatMap(toInstant(_, place.zoneId)))
        val reported =
          movement.reported_ts.orElse(movement.reported_local.flatMap(toInstant(_, place.zoneId)))
        (event, reported) match {
          case (Some(at), Some(told))
              if !ofAnyAge && Duration.between(at, told).compareTo(AllowedLateness) > 0 =>
            reject("LATE_BEYOND_WINDOW", s"happened at $at, reported at $told")
          case (Some(at), Some(told)) =>
            Outcome.accept(
              WagonReportRow(
                source = movement._source,
                wagon_no = movement.wagon_no,
                event_type = movement.event_type,
                location_id = place.locationId,
                event_ts = at,
                train_uid = movement.train_uid,
                track = movement.track,
                reported_ts = told
              )
            )
          case _ => reject("NONEXISTENT_LOCAL_TIME", s"the clocks in ${place.zone} skipped this hour")
        }
    }
  }

  /** The first of the two if the hour is repeated in autumn, nothing if it is skipped in spring. */
  private def toInstant(clock: LocalDateTime, zone: ZoneId): Option[Instant] =
    Option(zone.getRules.getValidOffsets(clock))
      .filterNot(_.isEmpty)
      .map(offsets => clock.toInstant(offsets.get(0)))

  /** Every day that a new report touches. Close to midnight it can also change which event survives on the
    * next day.
    */
  private[jobs] def affectedDates(reports: DataFrame): DataFrame = {
    val margin = expr(s"INTERVAL ${Tolerance.toSeconds} SECONDS")
    reports
      .select(explode(array(to_date(col("event_ts") - margin), to_date(col("event_ts") + margin))).as("day"))
      .distinct()
  }

  private def onDays(days: Seq[LocalDate]): Column =
    days
      .map { day =>
        val start = day.atStartOfDay(ZoneOffset.UTC).toInstant
        col("event_ts") >= start && col("event_ts") < start.plus(Duration.ofDays(1))
      }
      .reduce(_ || _)

  /** One event per group of reports about the same thing at nearly the same time. */
  private[jobs] def survivors(reports: DataFrame): DataFrame = {
    val same = Window.partitionBy("wagon_no", "event_type", "location_id").orderBy("event_ts", "source")
    val gap = col("event_ts").cast("long") - lag(col("event_ts").cast("long"), 1).over(same)
    val trust = Trust.zipWithIndex.foldRight(lit(Trust.size)) { case ((source, rank), otherwise) =>
      when(col("source") === source, rank).otherwise(otherwise)
    }
    val group = Seq("wagon_no", "event_type", "location_id", "group").map(col)
    reports
      .withColumn("starts", when(gap <= Tolerance.toSeconds, 0).otherwise(1))
      .withColumn("group", sum("starts").over(same.rowsBetween(Window.unboundedPreceding, Window.currentRow)))
      .withColumn("rank", row_number().over(Window.partitionBy(group: _*).orderBy(trust, col("event_ts"))))
      .withColumn("reporters", size(collect_set("source").over(Window.partitionBy(group: _*))).cast("long"))
      .where(col("rank") === 1)
  }
}
