package io.railyard.jobs

import io.railyard.spark.{JobContext, JobResult, NoNewData, SparkJob}
import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions._

/** Were the trains on time? `gold.train_punctuality` has every planned train, `gold.train_otp_daily` the
  * shares per day, company and route. Both are drafts on the branch of this run.
  *
  * Parameter: `affected_dates`. What counts is the arrival at the terminus.
  */
object OtpGold extends SparkJob {

  override val name = "otp-gold"

  override def run(context: JobContext): JobResult = {
    val spark = context.spark
    import spark.implicits._
    val dates = context.args.dates("affected_dates")
    if (dates.isEmpty) throw new NoNewData("no affected dates")
    val onDates = $"service_date".isin(dates: _*)
    val trains = punctuality(
      Tables.ScheduleEffective.read(spark).where(onDates),
      Tables.TrainPassing.read(spark).where(onDates)
    ).persist()
    val days = daily(trains)
    Tables.Train.draft(context.args.branch, trains, onDates)
    Tables.OtpDay.draft(context.args.branch, days, onDates)
    val result = JobResult(rowsIn = trains.count(), rowsOut = days.count(), affectedDates = dates)
    trains.unpersist()
    result
  }

  /** Starts from the plan and not from the reports: a train that never showed up must not disappear from the
    * numbers.
    */
  private[jobs] def punctuality(schedule: DataFrame, passings: DataFrame): DataFrame = {
    val planned = schedule
      .groupBy("train_uid", "service_date", "ru_code")
      .agg(
        min_by(col("location_id"), col("seq")).as("origin_id"),
        max_by(col("location_id"), col("seq")).as("terminus_id"),
        max_by(col("planned_arrival_ts"), col("seq")).as("planned_arrival_ts")
      )
    val cancelled = passings
      .where(col("event_type") === "CANCELLED")
      .select("train_uid")
      .distinct()
      .withColumn("cancelled", lit(true))
    val arrivals = passings
      .where(col("event_type") === "ARRIVAL")
      .select(
        col("train_uid"),
        col("location_id").as("terminus_id"),
        col("actual_ts").as("actual_arrival_ts"),
        col("delay_s")
      )
    planned
      .join(arrivals, Seq("train_uid", "terminus_id"), "left")
      .join(cancelled, Seq("train_uid"), "left")
      .withColumn(
        "outcome",
        when(col("cancelled"), "CANCELLED")
          .when(col("actual_arrival_ts").isNotNull, "RAN")
          .otherwise("UNKNOWN")
      )
  }

  /** The shares per day, company and route. */
  private[jobs] def daily(trains: DataFrame): DataFrame = {
    val ran = col("outcome") === "RAN"
    def number(condition: Column): Column = sum(when(condition, 1L).otherwise(0L))
    val minutes = when(ran, col("delay_s") / 60.0)
    trains
      .groupBy("service_date", "ru_code", "origin_id", "terminus_id")
      .agg(
        count(lit(1)).as("planned"),
        number(ran).as("ran"),
        number(col("outcome") === "CANCELLED").as("cancelled"),
        number(ran && col("delay_s") <= 5 * 60).as("on_time_5"),
        number(ran && col("delay_s") <= 15 * 60).as("on_time_15"),
        avg(minutes).as("mean_delay_min"),
        percentile(minutes, lit(0.9)).as("p90_delay_min")
      )
  }
}
