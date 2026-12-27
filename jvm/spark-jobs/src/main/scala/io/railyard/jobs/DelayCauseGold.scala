package io.railyard.jobs

import java.time.{LocalDate, ZoneOffset}

import io.railyard.jobs.KnockOn.{Cause, Part}
import io.railyard.spark.{JobContext, JobResult, NoNewData, SparkJob}
import org.apache.spark.sql.{DataFrame, Dataset}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

/** Who or what made the trains late? `gold.delay_cause` explains each delay, `gold.delay_attribution_daily`
  * adds up the minutes. Both are drafts on the branch of this run.
  *
  * Four steps: where did a train lose time (segment), what does the infrastructure manager say about it
  * (allocate), if it waited for another train, what had delayed that one (trace), and was the weather bad
  * there and then (flag).
  *
  * Parameter: `affected_dates`. The day after is worked out again too, because delays travel through the
  * night.
  */
object DelayCauseGold extends SparkJob {

  override val name = "delay-attribution-gold"

  /** How far back the trains go whose delays can still be the cause of today's. */
  private val DaysBefore = 2

  override def run(context: JobContext): JobResult = {
    val spark = context.spark
    import spark.implicits._
    val affected = context.args.dates("affected_dates")
    if (affected.isEmpty) throw new NoNewData("no affected dates")
    val dates = affected.flatMap(date => Seq(date, date.plusDays(1))).distinct.sorted
    val relevant = dates.flatMap(date => (0L to DaysBefore.toLong).map(date.minusDays)).distinct
    def on(days: Seq[LocalDate]) = $"service_date".isin(days: _*)

    val gains = segment(Tables.TrainPassing.read(spark).where(on(relevant)))
    val parts = allocate(gains, Tables.DelayReport.read(spark).where(on(relevant) && $"is_latest"))
    // A day more, because service dates are local and events are in UTC
    val since = relevant.min.minusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant
    val waits = waitedFor(
      Tables.WagonEvent.read(spark).where($"event_ts" >= since),
      Tables.TrainPassing.read(spark).where(on(relevant))
    )
    val causes = explain(parts, waits).where(on(dates))
    val flagged = flagWeather(causes, Tables.Weather.read(spark)).persist()
    log.info(
      s"delays of ${dates.head} to ${dates.last}, with trains since ${relevant.min} as possible causes"
    )

    val days = daily(flagged)
    Tables.DelayCause.draft(context.args.branch, flagged, on(dates))
    Tables.DelayDay.draft(context.args.branch, days, on(dates))
    val result = JobResult(rowsIn = flagged.count(), rowsOut = days.count(), affectedDates = dates)
    flagged.unpersist()
    result
  }

  /** The delay that each train has gained at each place since the timing point before. Time that it made up
    * again does not count against anybody.
    */
  private[jobs] def segment(passings: DataFrame): DataFrame = {
    val along = Window.partitionBy("train_uid").orderBy(col("seq"), col("actual_ts"))
    passings
      .where(col("delay_s").isNotNull)
      .withColumn(
        "gained",
        greatest(col("delay_s") - coalesce(lag("delay_s", 1).over(along), lit(0L)), lit(0L))
      )
      .groupBy("train_uid", "service_date", "location_id")
      .agg(sum("gained").as("gained_s"), min("actual_ts").as("at"))
      .withColumn("train_gained_s", sum("gained_s").over(Window.partitionBy("train_uid")))
      .where(col("gained_s") > 0)
  }

  /** Splits what was gained at a place among the causes reported for it, in proportion to their minutes. What
    * nobody has explained stays visible as unattributed.
    */
  private[jobs] def allocate(gains: DataFrame, reports: DataFrame): DataFrame = {
    val place = Window.partitionBy("train_uid", "location_id")
    gains
      .join(
        reports.select(
          "train_uid",
          "location_id",
          "cause_seq",
          "minutes",
          "cause_code",
          "cause_group",
          "responsible_party"
        ),
        Seq("train_uid", "location_id"),
        "left"
      )
      // At least one minute, so that a report of nothing does not divide by nothing
      .withColumn("weight", greatest(col("minutes"), lit(1)))
      .withColumn("share", col("weight") / sum("weight").over(place))
      .withColumn("seconds", col("gained_s") * col("share"))
      .na
      .fill(Map("cause_code" -> "", "cause_group" -> "UNATTRIBUTED", "responsible_party" -> "UNKNOWN"))
  }

  /** Which late train did a train wait for? The one that brought the last of its wagons, as far as that one
    * was late.
    */
  private[jobs] def waitedFor(events: DataFrame, passings: DataFrame): DataFrame = {
    val visit = Window
      .partitionBy("wagon_no", "location_id")
      .orderBy("event_ts")
      .rowsBetween(Window.unboundedPreceding, -1)
    val late = passings
      .where(col("event_type") === "ARRIVAL" && col("delay_s") >= 10 * 60)
      .select(col("train_uid").as("inbound"), col("location_id"))
    events
      .withColumn(
        "inbound",
        last(when(col("event_type") === "ARRIVED", col("train_uid")), ignoreNulls = true).over(visit)
      )
      .withColumn(
        "ready_at",
        last(when(col("event_type") === "CLASSIFIED", col("event_ts")), ignoreNulls = true).over(visit)
      )
      .where(col("event_type") === "ASSEMBLED" && col("inbound").isNotNull && col("ready_at").isNotNull)
      .join(late, Seq("inbound", "location_id"))
      .groupBy("train_uid", "location_id")
      .agg(max_by(col("inbound"), struct(col("ready_at"), col("inbound"))).as("waited_for"))
  }

  /** On the driver: these are only the delays of a few days, and following chains with joins would be slower
    * and harder to understand.
    */
  private def explain(parts: DataFrame, waits: DataFrame): Dataset[Explained] = {
    val spark = parts.sparkSession
    import spark.implicits._
    val rows = parts
      .join(waits, Seq("train_uid", "location_id"), "left")
      .select(partColumns.map(col): _*)
      .as[PartRow]
      .collect()
      .toSeq
    val known = rows.map { row =>
      val secondary = row.cause_group == "SECONDARY"
      Part(
        row.train_uid,
        row.location_id,
        Cause(row.cause_code, row.cause_group, row.responsible_party),
        row.seconds,
        row.waited_for.filter(_ => secondary)
      ) -> row
    }
    val origin = known.map { case (part, row) => (part.train, part.locationId, part.cause) -> row }.toMap
    KnockOn
      .trace(known.map(_._1))
      .map { traced =>
        val part = traced.part
        val row = origin((part.train, part.locationId, part.cause))
        Explained(
          train_uid = part.train,
          service_date = row.service_date,
          location_id = part.locationId,
          kind = if (part.cause.group == "SECONDARY") "SECONDARY" else "PRIMARY",
          cause_code = traced.root.code,
          cause_group = traced.root.group,
          responsible_party = traced.root.party,
          culprit_train_uid = part.waitedFor,
          seconds = traced.seconds,
          train_gained_s = row.train_gained_s,
          at = row.at
        )
      }
      .toDS()
  }

  /** A [[KnockOn.Part]] as Spark reads it, with what is only passed through. */
  final case class PartRow(
      train_uid: String,
      service_date: LocalDate,
      location_id: Int,
      at: java.time.Instant,
      train_gained_s: Long,
      seconds: Double,
      cause_code: String,
      cause_group: String,
      responsible_party: String,
      waited_for: Option[String]
  )

  /** A [[KnockOn.Traced]] as Spark writes it. Still without the weather. */
  final case class Explained(
      train_uid: String,
      service_date: LocalDate,
      location_id: Int,
      kind: String,
      cause_code: String,
      cause_group: String,
      responsible_party: String,
      culprit_train_uid: Option[String],
      seconds: Double,
      train_gained_s: Long,
      at: java.time.Instant
  )

  private val partColumns = Seq(
    "train_uid",
    "service_date",
    "location_id",
    "at",
    "train_gained_s",
    "seconds",
    "cause_code",
    "cause_group",
    "responsible_party",
    "waited_for"
  )

  /** Snow, storm or hard frost at the place and in the hour where the time was lost. */
  private[jobs] def flagWeather(causes: Dataset[Explained], weather: DataFrame): DataFrame = {
    val bad = coalesce(col("snowfall_cm") >= 1, lit(false)) ||
      coalesce(col("wind_speed_kmh") >= 60, lit(false)) || coalesce(col("temperature_c") <= -10, lit(false))
    val hours = weather.select(col("location_id"), col("hour_utc"), bad.as("bad_weather"))
    causes
      .withColumn("hour_utc", date_trunc("hour", col("at")))
      .join(hours, Seq("location_id", "hour_utc"), "left")
  }

  /** The minutes per day, for the dashboard. */
  private[jobs] def daily(causes: DataFrame): DataFrame =
    causes
      .groupBy("service_date", "kind", "cause_group", "responsible_party")
      .agg(
        (sum("seconds") / 60).as("minutes"),
        (sum(when(col("bad_weather"), col("seconds")).otherwise(0.0)) / 60).as("bad_weather_minutes"),
        countDistinct("train_uid").as("trains")
      )
}
