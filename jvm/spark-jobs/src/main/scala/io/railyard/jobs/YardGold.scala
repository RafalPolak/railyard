package io.railyard.jobs

import java.time.{Duration, LocalDate, ZoneOffset}
import java.time.temporal.ChronoUnit

import io.railyard.spark.{JobContext, JobResult, NoNewData, SparkJob}
import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

/** How long wagons wait in the yards, and how full the tracks are: `gold.yard_dwell_daily` and
  * `gold.yard_track_occupancy_hourly`, as drafts on the branch of this run.
  *
  * Parameter: `affected_dates`. A wagon that turns out to have arrived on Monday changes the stock of Tuesday
  * as well, so everything from the first affected day to the last known event is worked out again.
  */
object YardGold extends SparkJob {

  override val name = "yard-dwell-gold"

  /** A wagon that nobody has seen for this long is not in the yard any more. Somebody has lost its departure.
    */
  private val Forgotten = Duration.ofDays(30)

  /** A simulation may run ahead of our clock. A partner's clock that is wrong by years must not create years
    * of empty days.
    */
  private val Ahead = Duration.ofDays(31)

  override def run(context: JobContext): JobResult = {
    val spark = context.spark
    import spark.implicits._
    val affected = context.args.dates("affected_dates")
    val events = Tables.WagonEvent.read(spark).where($"event_ts" < context.args.asOf.plus(Ahead))
    val lastDay = events.select(max(to_date($"event_ts"))).as[Option[LocalDate]].head()
    val days = for {
      last <- lastDay.toSeq if affected.nonEmpty
      day <- 0L to affected.min.until(last, ChronoUnit.DAYS)
    } yield affected.min.plusDays(day)
    if (days.isEmpty) throw new NoNewData("no wagon events on the affected days or later")

    val from = days.head.atStartOfDay(ZoneOffset.UTC).toInstant
    val known = events.where($"event_ts" >= from.minus(Forgotten))
    val yards =
      context.reference.table(spark, "ref.locations").where("active AND kind = 'YARD'").select("location_id")
    val visits = visitsOf(known, yards).persist()
    val calendar = yards.crossJoin(days.toDF("day"))

    val branch = context.args.branch
    val perDay = daily(visits, known, calendar).persist()
    log.info(s"${days.head} to ${days.last} from ${visits.count()} visits")
    Tables.YardDay.draft(branch, perDay, $"day" >= days.head)
    val until = days.last.plusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant
    val tracks = occupancy(visits, known).where($"hour_utc" >= from && $"hour_utc" < until)
    Tables.TrackHour.draft(branch, tracks, $"hour_utc" >= from)

    val result = JobResult(rowsIn = visits.count(), rowsOut = perDay.count(), affectedDates = days)
    visits.unpersist()
    perDay.unpersist()
    result
  }

  /** Events of the same second in the order of a wagon's life. */
  private[jobs] val orderOfLife: Column = {
    val order = Seq("ARRIVED", "BAD_ORDERED", "INSPECTED", "HUMPED", "CLASSIFIED", "ASSEMBLED", "DEPARTED")
    order.zipWithIndex.foldLeft(lit(order.size): Column) { case (otherwise, (kind, place)) =>
      when(col("event_type") === kind, place).otherwise(otherwise)
    }
  }

  /** The stay of a wagon in a yard, from its events.
    *
    * Reports get lost. If the arrival is missing, the first thing that happened in the yard stands for it. If
    * the departure is missing but the wagon was seen elsewhere later, the last thing does. Otherwise a single
    * lost report would leave a wagon in the yard forever.
    */
  private[jobs] def visitsOf(events: DataFrame, yards: DataFrame): DataFrame = {
    val life = Window.partitionBy("wagon_no").orderBy(col("event_ts"), orderOfLife)
    def of(kind: String, value: Column = col("event_ts")): Column = when(col("event_type") === kind, value)
    // It goes on being the same visit as long as nothing says otherwise
    val goesOn = col("last_place") === col("location_id") && col("last_event") =!= "DEPARTED" &&
      col("event_type") =!= "ARRIVED"

    events
      .withColumn("last_place", lag("location_id", 1).over(life))
      .withColumn("last_event", lag("event_type", 1).over(life))
      .withColumn("begins", when(goesOn, 0).otherwise(1))
      .withColumn("visit", sum("begins").over(life.rowsBetween(Window.unboundedPreceding, Window.currentRow)))
      .groupBy("wagon_no", "visit", "location_id")
      .agg(
        min(of("ARRIVED")).as("arrival"),
        max(of("DEPARTED")).as("departure"),
        min("event_ts").as("first_seen"),
        max("event_ts").as("last_seen"),
        max(of("CLASSIFIED")).as("classified_at"),
        max(of("CLASSIFIED", col("track"))).as("track"),
        max(of("ASSEMBLED")).as("assembled_at"),
        max(coalesce(of("BAD_ORDERED", lit(true)), lit(false))).as("bad_order")
      )
      .withColumn("seen_later", col("visit") < max("visit").over(Window.partitionBy("wagon_no")))
      .join(broadcast(yards), "location_id")
      .select(
        col("wagon_no"),
        col("location_id"),
        coalesce(col("arrival"), col("first_seen")).as("arrived_at"),
        coalesce(col("departure"), when(col("seen_later"), col("last_seen"))).as("departed_at"),
        col("arrival").isNull.as("arrival_inferred"),
        (col("departure").isNull && col("seen_later")).as("departure_inferred"),
        col("bad_order"),
        col("track"),
        col("classified_at"),
        col("assembled_at")
      )
  }

  private def daily(visits: DataFrame, events: DataFrame, calendar: DataFrame): DataFrame = {
    val key = Seq("location_id", "day")
    val hours = (col("departed_at").cast("long") - col("arrived_at").cast("long")) / 3600
    val arrivals = visits
      .groupBy(col("location_id"), to_date(col("arrived_at")).as("day"))
      .agg(count(lit(1)).as("wagons_in"), sum(col("arrival_inferred").cast("int")).as("inferred_in"))
    val departures = visits
      .where(col("departed_at").isNotNull)
      .groupBy(col("location_id"), to_date(col("departed_at")).as("day"))
      .agg(
        count(lit(1)).as("wagons_out"),
        percentile(hours, lit(0.5)).as("dwell_p50_h"),
        percentile(hours, lit(0.9)).as("dwell_p90_h"),
        sum(col("departure_inferred").cast("int")).as("inferred_out")
      )
    // Counted at midnight and not as "yesterday plus in minus out", so that the audit can compare the two.
    val midnight = col("day").cast("timestamp")
    def present(at: Column): Column =
      coalesce(
        sum(when(col("arrived_at") < at && (col("departed_at").isNull || col("departed_at") >= at), 1)),
        lit(0L)
      )
    val stock = calendar
      .join(visits, "location_id")
      .groupBy(key.map(col): _*)
      .agg(present(midnight).as("stock_start"), present(midnight + expr("INTERVAL 1 DAY")).as("stock_end"))
    val humped = events
      .where(col("event_type") === "HUMPED")
      .groupBy(col("location_id"), date_trunc("hour", col("event_ts")).as("hour"))
      .count()
      .groupBy(col("location_id"), to_date(col("hour")).as("day"))
      .agg(max("count").as("peak_humped_per_hour"))
    val broken = events
      .where(col("event_type") === "BAD_ORDERED")
      .groupBy(col("location_id"), to_date(col("event_ts")).as("day"))
      .agg(count(lit(1)).as("bad_orders"))
    Seq(arrivals, departures, stock, humped, broken)
      .foldLeft(calendar)(_.join(_, key, "left"))
      .na
      .fill(
        0L,
        Seq("wagons_in", "wagons_out", "stock_start", "stock_end", "peak_humped_per_hour", "bad_orders")
      )
      .withColumn("inferred", coalesce(col("inferred_in"), lit(0L)) + coalesce(col("inferred_out"), lit(0L)))
  }

  /** A wagon stands on its classification track until it is coupled to a train. Wagons that are still there
    * count up to the last event that we know of: the future is not empty, it is unknown.
    */
  private[jobs] def occupancy(visits: DataFrame, events: DataFrame): DataFrame = {
    val now = events.agg(max("event_ts").as("now"))
    val hour = expr("INTERVAL 1 HOUR")
    visits
      .where(col("classified_at").isNotNull && col("track").isNotNull)
      .crossJoin(broadcast(now))
      .withColumn("until", coalesce(col("assembled_at"), col("departed_at"), col("now")))
      .where(col("until") >= col("classified_at"))
      .withColumn(
        "hour_utc",
        explode(sequence(date_trunc("hour", col("classified_at")), date_trunc("hour", col("until")), hour))
      )
      .withColumn(
        "seconds",
        least(col("until"), col("hour_utc") + hour).cast("long") -
          greatest(col("classified_at"), col("hour_utc")).cast("long")
      )
      .groupBy("location_id", "track", "hour_utc")
      .agg(
        (sum("seconds") / 3600.0).as("wagons_avg"),
        sum(when(date_trunc("hour", col("classified_at")) === col("hour_utc"), 1).otherwise(0))
          .as("wagons_in")
      )
  }
}
