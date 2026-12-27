package io.railyard.jobs

import java.time.{Instant, LocalDate}
import java.time.temporal.ChronoUnit

import io.railyard.spark.{JobContext, JobResult, Place, SparkJob}
import org.apache.spark.sql.{DataFrame, Dataset, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

/** What the timetable says at a given time, worked out from all files ever received.
  *
  * Files are ordered by when they were extracted, not by when they arrived. So a corrected file that comes
  * late still takes its proper place, and running a job twice gives the same answer.
  */
object TimetableState {

  /** For each date, the schedules known on the evening before: the last full file and the changes after it.
    */
  def on(dates: DataFrame, records: DataFrame): DataFrame = {
    val known = records.join(dates, to_date(col("extracted_at")) < col("service_date"))
    val sinceFull = known
      .withColumn(
        "last_full",
        max(when(col("is_full"), col("extracted_at"))).over(Window.partitionBy("service_date"))
      )
      .where(col("extracted_at") >= col("last_full"))
    val newest = Window
      .partitionBy("service_date", "schedule_uid", "valid_from", "stp")
      .orderBy(col("extracted_at").desc, col("_record_offset").desc)
    sinceFull
      .withColumn("age", row_number().over(newest))
      .where(col("age") === 1 && col("transaction") =!= "DELETE")
      .drop("age", "last_full")
  }

  /** One schedule per train and date: a cancellation beats an overlay or a new train, which beat the
    * permanent one.
    */
  def effective(state: DataFrame): DataFrame = {
    val rank = when(col("stp") === "CANCELLED", 3).when(col("stp") === "PERMANENT", 1).otherwise(2)
    val strongest = Window.partitionBy("service_date", "schedule_uid").orderBy(col("rank").desc)
    state
      .where(col("service_date").between(col("valid_from"), col("valid_to")))
      .where(expr("substring(days_run, weekday(service_date) + 1, 1)") === "1")
      .withColumn("rank", rank)
      .withColumn("place", row_number().over(strongest))
      .where(col("place") === 1 && col("stp") =!= "CANCELLED")
      .drop("rank", "place")
  }
}

/** The timetable as it stands after the newest file: `silver.schedule` and `silver.schedule_stop`. */
object TimetableSilver extends SparkJob {

  override val name = "timetable-silver"

  override def run(context: JobContext): JobResult = {
    val records = Tables.Timetables.records.read(context.spark)
    val afterLast = records.select(date_add(max(to_date(col("extracted_at"))), 1).as("service_date"))
    val state =
      TimetableState.on(afterLast, records).withColumn("announced_at", col("extracted_at")).persist()
    val stops = state.select(col("schedule_uid"), col("valid_from"), col("stp"), posexplode(col("stops")))
    Tables.Schedule.replaceWhere(state, lit(true))
    Tables.ScheduleStop.replaceWhere(
      stops.select(
        col("schedule_uid"),
        col("valid_from"),
        col("stp"),
        (col("pos") + 1).as("seq"),
        col("col.tiploc"),
        col("col.arrival_s"),
        col("col.departure_s"),
        col("col.pass_s")
      ),
      lit(true)
    )
    val schedules = state.count()
    state.unpersist()
    JobResult(rowsIn = records.count(), rowsOut = schedules)
  }
}

/** Which trains run on which day, and when, in UTC: `silver.schedule_effective`.
  *
  * Recomputes the days a new file can have changed: from the day after its extraction to two weeks after the
  * newest.
  */
object ScheduleEffective extends SparkJob {

  override val name = "schedule-effective"

  private val HorizonDays = 14

  override def run(context: JobContext): JobResult = {
    val spark = context.spark
    import spark.implicits._
    val files = context.landing.workList(context.args.required("work")).map(_.sha256)
    val records = Tables.Timetables.records.read(spark).persist()
    val firstChanged =
      RunFiles.of(records, files).select(min(to_date(col("extracted_at")))).as[Option[LocalDate]].head()
    val newest = records.select(max(to_date(col("extracted_at")))).as[Option[LocalDate]].head()
    val dates = for {
      first <- firstChanged.toSeq
      last <- newest.toSeq
      day <- 1L to first.until(last, ChronoUnit.DAYS) + HorizonDays
    } yield first.plusDays(day)
    records.unpersist()
    log.info(
      s"${files.size} new files change ${dates.headOption.fold("no day")(day => s"$day to ${dates.last}")}"
    )
    rebuild(context, dates)
  }

  /** Some days from all timetable records. */
  private[jobs] def rebuild(context: JobContext, dates: Seq[LocalDate]): JobResult = {
    val spark = context.spark
    import spark.implicits._
    val records = Tables.Timetables.records.read(spark).persist()
    val trains = TimetableState.effective(TimetableState.on(dates.toDF("service_date"), records))
    val planned = plan(spark, trains, context.reference.crosswalk(spark))
    val (rows, rejects) = Outcome.settle(planned, Tables.Timetables) { trips =>
      Tables.ScheduleEffective.replaceWhere(
        trips.select(explode($"stops")).select("col.*"),
        $"service_date".isin(dates: _*)
      )
    }
    records.unpersist()
    JobResult(rowsIn = rows + rejects, rowsOut = rows, rowsRejected = rejects, affectedDates = dates)
  }

  /** The stops of one train on one day. Kept together, because a train with an unknown stop is useless as a
    * whole.
    */
  final case class Trip(stops: Seq[EffectiveStopRow])

  /** The columns of the timetable that are needed to plan a trip. */
  final case class Train(
      _source: String,
      _file_sha256: String,
      _record_offset: Long,
      _ingested_at: Instant,
      service_date: LocalDate,
      schedule_uid: String,
      train_number: String,
      ru_code: Option[String],
      stp: String,
      stops: Seq[StopRow]
  )

  private def plan(
      spark: SparkSession,
      trains: DataFrame,
      crosswalk: Map[(String, String), Place]
  ): Dataset[Outcome[Trip]] = {
    import spark.implicits._
    trains.select(trainColumns.map(col): _*).as[Train].map(trip(_, crosswalk))
  }

  private val trainColumns = Seq(
    "_source",
    "_file_sha256",
    "_record_offset",
    "_ingested_at",
    "service_date",
    "schedule_uid",
    "train_number",
    "ru_code",
    "stp",
    "stops"
  )

  /** The stops of one train in our own places and in UTC, or the code that nobody knows. */
  private[jobs] def trip(train: Train, crosswalk: Map[(String, String), Place]): Outcome[Trip] = {
    val places = train.stops.map(stop => crosswalk.get(("TIPLOC", stop.tiploc)))
    val unknown = train.stops.zip(places).collect { case (stop, None) => stop.tiploc }
    if (unknown.nonEmpty) {
      val from = Origin(train._source, train._file_sha256, train._record_offset, train._ingested_at)
      Outcome.reject(from, name, "UNRESOLVED_LOCATION", s"TIPLOC ${unknown.mkString(", ")}", train.toString)
    } else {
      val clocks = train.stops.zip(places.flatten).map { case (stop, place) =>
        PlannedTimes.Clock(place.zoneId, stop.arrival_s.orElse(stop.pass_s), stop.departure_s)
      }
      val times = PlannedTimes.resolve(train.service_date, clocks)
      Outcome.accept(Trip(train.stops.indices.map { i =>
        EffectiveStopRow(
          service_date = train.service_date,
          train_uid = s"${train.train_number}/${train.service_date}",
          seq = i + 1,
          train_number = train.train_number,
          ru_code = train.ru_code,
          schedule_uid = train.schedule_uid,
          stp = train.stp,
          location_id = places(i).get.locationId,
          planned_arrival_ts = times(i).arrival,
          planned_departure_ts =
            times(i).departure.orElse(times(i).arrival.filter(_ => train.stops(i).pass_s.isDefined)),
          is_pass = train.stops(i).pass_s.isDefined
        )
      }))
    }
  }
}
