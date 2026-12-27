package io.railyard.jobs

import java.time.{Instant, LocalDateTime, LocalTime}
import scala.jdk.CollectionConverters._
import scala.jdk.OptionConverters._
import scala.reflect.runtime.universe.TypeTag

import io.railyard.parsers.{DelayReport, EventTime, Format, ParseResult, TimetableRecord, WagonMovement}
import io.railyard.spark.{JobContext, JobResult, LandedFile, Landing, Lineage, SparkJob}
import org.apache.spark.TaskContext
import org.apache.spark.sql.{Dataset, SparkSession}

/** Files to bronze: every record typed, with its origin. The Java parsers run inside the Spark tasks.
  *
  * Parameters: `domain`, and `work`, the URI of the work list.
  */
object BronzeLoad extends SparkJob {

  override val name = "bronze-load"

  override def run(context: JobContext): JobResult = {
    val files = context.landing.workList(context.args.required("work"))
    val (domain, sources) = (context.args.required("domain"), files.map(_.source).distinct.sorted)
    log.info(s"parsing ${files.size} files of $domain from ${sources.mkString(", ")}")
    val (rows, rejects) = load(context, files, domain)
    JobResult(rowsIn = rows + rejects, rowsOut = rows, rowsRejected = rejects)
  }

  /** Parses files into the two tables of their domain.
    *
    * @return
    *   the number of rows and of rejects
    */
  private[jobs] def load(context: JobContext, files: Seq[LandedFile], domain: String): (Long, Long) = {
    val load = new Load(context.spark, context.landing, files, context.args.asOf)
    Lineage.reads("landing", domain)
    domain match {
      case "timetables"    => load.into(Tables.Timetables)(timetable)
      case "wagon_events"  => load.into(Tables.WagonEvents)(wagonMovement)
      case "delay_reports" => load.into(Tables.DelayReports)(delayReport)
      case other           => throw new IllegalArgumentException(s"unknown domain $other")
    }
  }

  private final class Load(spark: SparkSession, landing: Landing, files: Seq[LandedFile], asOf: Instant) {

    import spark.implicits._

    def into[T <: Product: TypeTag](
        tables: Tables.BronzeTables
    )(toRow: (LandedFile, Origin, Any) => T): (Long, Long) = {
      // Plain values for the closure: this class itself must not travel to the executors.
      val (io, ingestedAt) = (landing, asOf)
      val partitions = math.min(files.size, spark.sparkContext.defaultParallelism)
      val outcomes: Dataset[Outcome[T]] = spark
        .createDataset(files)
        .repartition(partitions)
        .flatMap(file => read(io, file, ingestedAt, toRow))
      Outcome.settle(outcomes, tables)(rows => tables.records.insertNew(rows.toDF(), Tables.RecordKey))
    }
  }

  /** Lazy, so that the size of a file does not matter. The file is closed when the task ends, and after it
    * the connection of this task: whatever was registered last runs first.
    */
  private def read[T](
      landing: Landing,
      file: LandedFile,
      ingestedAt: Instant,
      toRow: (LandedFile, Origin, Any) => T
  ): Iterator[Outcome[T]] = {
    TaskContext.get().addTaskCompletionListener[Unit](_ => landing.close())
    val stream = landing.open(file.uri)
    TaskContext.get().addTaskCompletionListener[Unit](_ => stream.close())
    Format.of(file.format).parser.parse(stream).iterator.asScala.map { result =>
      val origin = Origin(file.source, file.sha256, result.asInstanceOf[ParseResult[_]].offset, ingestedAt)
      result match {
        case good: ParseResult.Parsed[_]  => Outcome.accept(toRow(file, origin, good.value))
        case bad: ParseResult.Rejected[_] =>
          Outcome.reject(origin, "parse", bad.error.reason.name, bad.error.detail, bad.raw)
      }
    }
  }

  // The format decides the type of the parsed value, which the compiler cannot see across the registry.

  private val timetable: (LandedFile, Origin, Any) => TimetableRow = (file, from, value) => {
    val record = value.asInstanceOf[TimetableRecord]
    TimetableRow(
      from.source,
      from.sha256,
      from.offset,
      from.ingestedAt,
      file.schemaVersion,
      extracted_at = record.header.extractedAt,
      file_reference = record.header.reference,
      is_full = record.header.full,
      transaction = record.transaction.name,
      schedule_uid = record.uid,
      valid_from = record.from,
      valid_to = record.to,
      days_run = record.days,
      train_number = record.trainNumber,
      stp = record.stp.name,
      ru_code = record.ru.toScala,
      stops = record.stops.asScala.toSeq.map { stop =>
        StopRow(stop.tiploc, seconds(stop.arrival), seconds(stop.departure), seconds(stop.pass))
      }
    )
  }

  private def seconds(time: java.util.Optional[LocalTime]): Option[Int] = time.toScala.map(_.toSecondOfDay)

  private val wagonMovement: (LandedFile, Origin, Any) => WagonMovementRow = (file, from, value) => {
    val movement = value.asInstanceOf[WagonMovement]
    WagonMovementRow(
      from.source,
      from.sha256,
      from.offset,
      from.ingestedAt,
      file.schemaVersion,
      wagon_no = movement.wagonNumber,
      event_type = movement.`type`.name,
      code_system = movement.codeSystem,
      location_code = movement.locationCode,
      event_ts = exact(movement.eventTime),
      event_local = local(movement.eventTime),
      train_uid = movement.train.toScala.map(_.toString),
      track = movement.track.toScala,
      reported_ts = exact(movement.reportedAt),
      reported_local = local(movement.reportedAt)
    )
  }

  private def exact(time: EventTime): Option[Instant] = time match {
    case exact: EventTime.Exact => Some(exact.instant)
    case _                      => None
  }

  private def local(time: EventTime): Option[LocalDateTime] = time match {
    case local: EventTime.Local => Some(local.clock)
    case _                      => None
  }

  private val delayReport: (LandedFile, Origin, Any) => DelayReportRow = (file, from, value) => {
    val report = value.asInstanceOf[DelayReport]
    DelayReportRow(
      from.source,
      from.sha256,
      from.offset,
      from.ingestedAt,
      file.schemaVersion,
      train_uid = report.train.toString,
      service_date = report.train.originDepartureDate,
      tiploc = report.tiploc,
      cause_seq = report.causeSequence,
      version = report.version,
      minutes = report.minutes,
      cause_code = report.cause.code,
      cause_group = report.cause.group.name,
      responsible_party = report.responsibleParty,
      recorded_at = report.recordedAt
    )
  }
}
