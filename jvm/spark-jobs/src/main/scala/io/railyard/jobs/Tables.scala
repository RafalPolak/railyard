package io.railyard.jobs

import java.time.{Instant, LocalDate, LocalDateTime}
import scala.reflect.runtime.universe.TypeTag

import io.railyard.spark.LakeTable
import org.apache.spark.sql.Encoders
import org.apache.spark.sql.types.StructType

// Bronze: one row per record of a file, typed but not judged. The first columns say where it came from.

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

/** @param stage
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

/** @param planned_arrival_ts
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

/** @param source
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

object Tables {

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
  val DqResults: LakeTable = table[DqResultRow]("audit.dq_results", "days(checked_at)")
}
