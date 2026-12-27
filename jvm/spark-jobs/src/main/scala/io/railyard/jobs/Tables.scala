package io.railyard.jobs

import java.time.{Instant, LocalDate, LocalDateTime}
import scala.reflect.runtime.universe.TypeTag

import io.railyard.spark.LakeTable
import org.apache.spark.sql.Encoders
import org.apache.spark.sql.types.StructType

// Bronze: one row per record of a file, typed but not judged. The first columns say where it came from.

/** A schedule as one timetable file has stated it. */
final case class TimetableRow(
    _source: String,
    _file_sha256: String,
    _record_offset: Long,
    _ingested_at: Instant,
    _schema_version: String,
    extracted_at: LocalDateTime,
    file_reference: String,
    is_full: Boolean,
    transaction: String,
    schedule_uid: String,
    valid_from: LocalDate,
    valid_to: LocalDate,
    days_run: String,
    train_number: String,
    stp: String,
    ru_code: Option[String],
    stops: Seq[StopRow]
)

/** Printed clock times in seconds after midnight. */
final case class StopRow(
    tiploc: String,
    arrival_s: Option[Int],
    departure_s: Option[Int],
    pass_s: Option[Int]
)

/** A time is either exact (`_ts`) or a clock on the wall somewhere (`_local`), never both. */
final case class WagonMovementRow(
    _source: String,
    _file_sha256: String,
    _record_offset: Long,
    _ingested_at: Instant,
    _schema_version: String,
    wagon_no: String,
    event_type: String,
    code_system: String,
    location_code: String,
    event_ts: Option[Instant],
    event_local: Option[LocalDateTime],
    train_uid: Option[String],
    track: Option[Int],
    reported_ts: Option[Instant],
    reported_local: Option[LocalDateTime]
)

/** One statement about the cause of one delay. A later version replaces it. */
final case class DelayReportRow(
    _source: String,
    _file_sha256: String,
    _record_offset: Long,
    _ingested_at: Instant,
    _schema_version: String,
    train_uid: String,
    service_date: LocalDate,
    tiploc: String,
    cause_seq: Int,
    version: Int,
    minutes: Int,
    cause_code: String,
    cause_group: String,
    responsible_party: String,
    recorded_at: Instant
)

/** A record of a file that could not be used.
  *
  * @param stage
  *   which step refused the record: `parse`, or the name of a silver job
  */
final case class RejectRow(
    _source: String,
    _file_sha256: String,
    _record_offset: Long,
    _ingested_at: Instant,
    stage: String,
    reason_code: String,
    detail: String,
    raw: String
)

// Silver: one meaning, whoever reported it. Locations are ours, times are UTC.

/** A schedule of the current timetable. For one train there can be a permanent one and changes to it. */
final case class ScheduleRow(
    schedule_uid: String,
    valid_from: LocalDate,
    stp: String,
    valid_to: LocalDate,
    days_run: String,
    train_number: String,
    ru_code: Option[String],
    announced_at: LocalDateTime
)

/** A stop of a schedule, with printed clock times in seconds after midnight. */
final case class ScheduleStopRow(
    schedule_uid: String,
    valid_from: LocalDate,
    stp: String,
    seq: Int,
    tiploc: String,
    arrival_s: Option[Int],
    departure_s: Option[Int],
    pass_s: Option[Int]
)

/** A stop of a train that runs on one day, on the time line.
  *
  * @param planned_arrival_ts
  *   at a stop that is only passed, the same as the departure
  */
final case class EffectiveStopRow(
    service_date: LocalDate,
    train_uid: String,
    seq: Int,
    train_number: String,
    ru_code: Option[String],
    schedule_uid: String,
    stp: String,
    location_id: Int,
    planned_arrival_ts: Option[Instant],
    planned_departure_ts: Option[Instant],
    is_pass: Boolean
)

/** What one partner said about one event, once. */
final case class WagonReportRow(
    source: String,
    wagon_no: String,
    event_type: String,
    location_id: Int,
    event_ts: Instant,
    train_uid: Option[String],
    track: Option[Int],
    reported_ts: Instant
)

/** What has happened to a wagon, once, however many partners have reported it.
  *
  * @param source
  *   the partner whose version of the event we believe
  * @param reporters
  *   how many partners reported it
  */
final case class WagonEventRow(
    wagon_no: String,
    event_type: String,
    location_id: Int,
    event_ts: Instant,
    train_uid: Option[String],
    track: Option[Int],
    reported_ts: Instant,
    source: String,
    reporters: Long
)

/** Bitemporal: about the train run of `service_date`, and what was believed from `recorded_at` to
  * `superseded_at`.
  */
final case class DelayFactRow(
    train_uid: String,
    service_date: LocalDate,
    location_id: Int,
    cause_seq: Int,
    version: Int,
    minutes: Int,
    cause_code: String,
    cause_group: String,
    responsible_party: String,
    recorded_at: Instant,
    superseded_at: Option[Instant],
    is_latest: Boolean
)

/** A message with its place in the topic. A topic that was deleted and created again has a new id. */
final case class TrainRunningRow(
    _topic_id: String,
    _kafka_partition: Int,
    _kafka_offset: Long,
    _ingested_at: Instant,
    _schema_version: String,
    message_id: String,
    train_uid: String,
    service_date: LocalDate,
    location_code: String,
    event_type: String,
    actual_ts: Instant,
    reported_at: Instant
)

/** The same as [[RejectRow]] for a message, which has a place in a topic instead of a file. */
final case class MessageRejectRow(
    _topic_id: String,
    _kafka_partition: Int,
    _kafka_offset: Long,
    _ingested_at: Instant,
    stage: String,
    reason_code: String,
    detail: String,
    raw: String
)

/** A train at a timing point. `delay_s` is missing for cancelled trains and for trains that nobody has
  * planned.
  */
final case class TrainPassingRow(
    train_uid: String,
    service_date: LocalDate,
    location_id: Int,
    event_type: String,
    seq: Option[Int],
    planned_ts: Option[Instant],
    actual_ts: Instant,
    delay_s: Option[Long],
    reported_at: Instant
)

/** One version of one row of the legacy fleet database.
  *
  * @param operation
  *   UPSERT, or DELETE and RESTORE for what the weekly comparison has found
  * @param effective_at
  *   since when it is true; `updated_at` is when the database learned it
  */
final case class FleetChangeRow(
    source_table: String,
    wagon_no: String,
    operation: String,
    effective_at: Instant,
    type_code: Option[String],
    payload_t: Option[Double],
    keeper_code: Option[String],
    maintenance_status: Option[String],
    updated_at: Instant,
    _ingested_at: Instant
)

/** SCD2: what was true about a wagon from `valid_from` to `valid_to`. */
final case class WagonDimRow(
    wagon_no: String,
    valid_from: Instant,
    valid_to: Option[Instant],
    is_current: Boolean,
    is_deleted: Boolean,
    type_code: Option[String],
    payload_t: Option[Double],
    keeper_code: Option[String],
    maintenance_status: Option[String],
    hash_diff: String
)

/** Where a loaded wagon has to go. A code that nobody knows leaves the place empty. */
final case class ConsignmentRow(
    consignment_no: String,
    wagon_no: String,
    origin_id: Option[Int],
    destination_id: Option[Int],
    released_at: Instant,
    updated_at: Instant
)

/** One hour at one place. A value that the service does not know is missing. */
final case class WeatherRow(
    location_id: Int,
    hour_utc: Instant,
    temperature_c: Option[Double],
    precipitation_mm: Option[Double],
    snowfall_cm: Option[Double],
    wind_speed_kmh: Option[Double]
)

// Gold: answers to questions of the business.

/** A yard on one day (UTC). Dwell times are those of the wagons that left on this day.
  *
  * @param stock_end
  *   wagons in the yard at midnight
  * @param inferred
  *   arrivals and departures that nobody has reported, but that must have happened
  */
final case class YardDayRow(
    location_id: Int,
    day: LocalDate,
    wagons_in: Long,
    wagons_out: Long,
    stock_start: Long,
    stock_end: Long,
    dwell_p50_h: Option[Double],
    dwell_p90_h: Option[Double],
    peak_humped_per_hour: Long,
    bad_orders: Long,
    inferred: Long
)

/** One track of a yard in one hour.
  *
  * @param wagons_avg
  *   wagons on the track, averaged over the hour
  */
final case class TrackHourRow(
    location_id: Int,
    track: Int,
    hour_utc: Instant,
    wagons_avg: Double,
    wagons_in: Long
)

/** One train on one day, from start to end.
  *
  * @param outcome
  *   RAN, CANCELLED, or UNKNOWN as long as nobody has seen it at its terminus
  */
final case class TrainRow(
    train_uid: String,
    service_date: LocalDate,
    ru_code: Option[String],
    origin_id: Int,
    terminus_id: Int,
    planned_arrival_ts: Option[Instant],
    actual_arrival_ts: Option[Instant],
    delay_s: Option[Long],
    outcome: String
)

/** How punctual the trains of one company were on one route and day. */
final case class OtpDayRow(
    service_date: LocalDate,
    ru_code: Option[String],
    origin_id: Int,
    terminus_id: Int,
    planned: Long,
    ran: Long,
    cancelled: Long,
    on_time_5: Long,
    on_time_15: Long,
    mean_delay_min: Option[Double],
    p90_delay_min: Option[Double]
)

/** A part of the delay of a train that has one cause.
  *
  * @param kind
  *   PRIMARY, or SECONDARY if the train only waited for another one. Then the cause is that of the other
  *   train
  * @param train_gained_s
  *   all delay that the train has gained on its way. The parts have to add up to it
  * @param bad_weather
  *   whether there was bad weather at the place and hour; missing if nobody knows
  */
final case class DelayCauseRow(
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
    bad_weather: Option[Boolean]
)

/** The minutes that one group of causes has cost on one day. */
final case class DelayDayRow(
    service_date: LocalDate,
    kind: String,
    cause_group: String,
    responsible_party: String,
    minutes: Double,
    bad_weather_minutes: Double,
    trains: Long
)

/** What we expected at `as_of` about the arrival of a loaded wagon.
  *
  * @param train_uid
  *   the train that it is on, `next_train_uid` the one that it will be put on
  * @param eta_ts
  *   missing if no train leads there
  * @param planned_eta_ts
  *   the arrival if all trains were on time from now on
  * @param slack_min
  *   how much later it could be ready without missing a train, at the tightest change
  * @param risk_reason
  *   MISSED_CONNECTION, NO_ROOM, TIGHT_CONNECTION, BAD_ORDER or NO_ROUTE
  */
final case class WagonEtaRow(
    as_of: Instant,
    wagon_no: String,
    consignment_no: String,
    destination_id: Int,
    location_id: Int,
    state: String,
    train_uid: Option[String],
    next_train_uid: Option[String],
    next_departure_ts: Option[Instant],
    changes: Option[Int],
    eta_ts: Option[Instant],
    planned_eta_ts: Option[Instant],
    slack_min: Option[Long],
    confidence: String,
    at_risk: Boolean,
    risk_reason: Option[String]
)

/** The result of one check in one run, for good. The warehouse has the same for a shorter time. */
final case class DqResultRow(
    run_id: String,
    checked_at: Instant,
    dataset: String,
    check_name: String,
    severity: String,
    passed: Boolean,
    observed: String,
    expected: String
)

/** Every table of the lake, in one place: its name, its columns and how it is partitioned. */
object Tables {

  /** The columns are those of the case class, so code and table cannot differ. */
  private def table[T <: Product: TypeTag](name: String, partitioning: String*): LakeTable = {
    // Scala's Int cannot be null and Iceberg would enforce that. What may be missing is a matter for the checks.
    val nullable = StructType.fromDDL(Encoders.product[T].schema.toDDL.replace(" NOT NULL", ""))
    LakeTable(name, nullable, Option(partitioning.mkString(", ")).filter(_.nonEmpty))
  }

  private val ByIngestion = "days(_ingested_at)"

  /** Domain of the landing zone to its bronze table and the table for its rejects. */
  final case class BronzeTables(records: LakeTable, rejects: LakeTable)

  private def bronze[T <: Product: TypeTag](name: String): BronzeTables =
    BronzeTables(
      table[T](s"bronze.$name", ByIngestion),
      table[RejectRow](s"bronze.${name}_rejects", ByIngestion)
    )

  val Timetables: BronzeTables = bronze[TimetableRow]("timetable_records")
  val WagonEvents: BronzeTables = bronze[WagonMovementRow]("wagon_events")
  val DelayReports: BronzeTables = bronze[DelayReportRow]("delay_reports")

  val RecordKey: Seq[String] = Seq("_file_sha256", "_record_offset")
  val RejectKey: Seq[String] = RecordKey :+ "stage"

  val Schedule: LakeTable = table[ScheduleRow]("silver.schedule")
  val ScheduleStop: LakeTable = table[ScheduleStopRow]("silver.schedule_stop")
  val ScheduleEffective: LakeTable = table[EffectiveStopRow]("silver.schedule_effective", "service_date")
  val WagonReport: LakeTable = table[WagonReportRow]("silver.wagon_event_report", "days(event_ts)")
  val WagonEvent: LakeTable = table[WagonEventRow]("silver.wagon_event", "days(event_ts)")
  val DelayReport: LakeTable = table[DelayFactRow]("silver.delay_report", "service_date")
  val Weather: LakeTable = table[WeatherRow]("silver.weather_hourly", "days(hour_utc)")
  val FleetChanges: LakeTable = table[FleetChangeRow]("bronze.wagon_master_changes")
  val WagonDim: LakeTable = table[WagonDimRow]("silver.dim_wagon")
  val Consignment: LakeTable = table[ConsignmentRow]("silver.consignment")
  val TrainRunning: LakeTable = table[TrainRunningRow]("bronze.train_running", ByIngestion)
  val TrainRunningRejects: LakeTable = table[MessageRejectRow]("bronze.train_running_rejects", ByIngestion)
  val TrainPassing: LakeTable = table[TrainPassingRow]("silver.train_running", "service_date")
  val MessageKey: Seq[String] = Seq("_topic_id", "_kafka_partition", "_kafka_offset")
  val YardDay: LakeTable = table[YardDayRow]("gold.yard_dwell_daily", "day")
  val TrackHour: LakeTable = table[TrackHourRow]("gold.yard_track_occupancy_hourly", "days(hour_utc)")
  val Train: LakeTable = table[TrainRow]("gold.train_punctuality", "service_date")
  val OtpDay: LakeTable = table[OtpDayRow]("gold.train_otp_daily", "service_date")
  val DelayCause: LakeTable = table[DelayCauseRow]("gold.delay_cause", "service_date")
  val DelayDay: LakeTable = table[DelayDayRow]("gold.delay_attribution_daily", "service_date")

  /** One small partition per forecast, so that one of them can be replaced. */
  val WagonEta: LakeTable = table[WagonEtaRow]("gold.wagon_eta", "as_of")

  /** What can be audited on a branch, published and exported. */
  val Gold: Seq[LakeTable] = Seq(YardDay, TrackHour, Train, OtpDay, DelayCause, DelayDay, WagonEta)
  val DqResults: LakeTable = table[DqResultRow]("audit.dq_results", "days(checked_at)")
}
