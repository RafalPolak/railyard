package io.railyard.jobs

import java.nio.charset.StandardCharsets
import java.time.{Instant, LocalDate}
import java.util.Properties
import scala.jdk.CollectionConverters._
import scala.util.Try

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.JsonNodeFactory
import io.railyard.domain.{DataError, LocationCode, TrainUid}
import io.railyard.spark.{JobContext, JobResult, Lineage, NoNewData, SparkJob}
import org.apache.kafka.clients.admin.{Admin, OffsetSpec}
import org.apache.kafka.common.TopicPartition
import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

/** Messages of the train describer: every schema version in, one shape out. */
private[jobs] object TrainRunningMessage {

  /** What every version of the message says, in our own types. */
  final case class Passing(
      messageId: String,
      train: TrainUid,
      location: LocationCode,
      eventType: String,
      actual: Instant,
      reportedAt: Instant
  )

  private val EventTypes = Set("DEPARTURE", "ARRIVAL", "PASS", "CANCELLED")

  /** Reads one message, or says why it cannot be read.
    *
    * @param version
    *   from the `schema-version` header; null if there is none
    * @param value
    *   null if the message has none. Kafka allows that, and it must not stop us
    */
  def parse(version: String, value: Array[Byte]): Either[String, Passing] =
    for {
      _ <- Either.cond(value != null, (), "empty")
      json <- Try(new ObjectMapper().readTree(value)).toEither.left.map(_ => "not JSON")
      latest <- upcast(version, json)
      passing <- Try(read(latest)).toEither.left.map(_.getMessage)
    } yield passing

  /** Turns older versions into the newest, so that the rest of the code knows only one. */
  private def upcast(version: String, json: JsonNode): Either[String, JsonNode] = version match {
    case "2" => Right(json)
    case "1" =>
      Try {
        val location = LocationCode.parse(text(json, "location"))
        val latest = json.deepCopy[com.fasterxml.jackson.databind.node.ObjectNode]()
        latest.putObject("location").put("country", location.country).put("code", location.primaryCode)
        latest.set[JsonNode]("actual_ts", json.get("event_ts"))
      }.toEither.left.map(_.getMessage)
    case other => Left(s"unknown schema version $other")
  }

  private def read(json: JsonNode): Passing = {
    val eventType = text(json, "event_type")
    require(EventTypes.contains(eventType), s"unknown event $eventType")
    Passing(
      messageId = text(json, "message_id"),
      train = new TrainUid(text(json, "train_number"), LocalDate.parse(text(json, "origin_departure_date"))),
      location =
        new LocationCode(text(json.path("location"), "country"), text(json.path("location"), "code")),
      eventType = eventType,
      actual = Instant.parse(text(json, "actual_ts")),
      reportedAt = Instant.parse(text(json, "reported_at"))
    )
  }

  private def text(json: JsonNode, field: String): String =
    Option(json.get(field))
      .filter(_.isTextual)
      .map(_.asText)
      .getOrElse(throw new IllegalArgumentException(s"$field is missing"))
}

/** New messages to `bronze.train_running`, once.
  *
  * Offsets play the role of a watermark: the DAG gives the job the offsets of the last good run and stores
  * the new ones only when silver is done. After a failure the same messages are read again and recognised by
  * their offset. So nothing is lost and nothing is doubled, without a streaming checkpoint that would have to
  * live somewhere (ADR-0014).
  *
  * Parameters: `topic`, `dead_letters`, and `watermark` with the topic id and the next offset per partition.
  */
object TrainRunningStream extends SparkJob {

  override val name = "train-running-stream"

  /** Per partition and run, so that a long backlog is worked off in portions that fit into memory. */
  private val MostMessages = 200000L

  /** With the field names that Spark's Kafka sink insists on. */
  final case class Header(key: String, value: Array[Byte])

  /** From (inclusive) to (exclusive). */
  private final case class Range(partition: Int, from: Long, to: Long)

  override def run(context: JobContext): JobResult = {
    val spark = context.spark
    import spark.implicits._
    val topic = context.args.required("topic")
    val (topicId, ranges) = newMessages(context, topic)
    // Without messages there is still something to do if the timetable came after its trains. If we said that there is
    // no news, silver would be skipped, and on a quiet topic these trains would never learn how late they were.
    if (ranges.forall(range => range.from == range.to) && TrainRunningSilver.plannedMeanwhile(spark).isEmpty)
      throw new NoNewData(s"no new messages in $topic")
    ranges
      .filter(range => range.from < range.to)
      .foreach(range => log.info(s"$topic/${range.partition}: offsets ${range.from} to ${range.to - 1}"))

    Lineage.reads("kafka", topic)
    val asOf = context.args.asOf
    val messages = spark.read
      .format("kafka")
      .option("kafka.bootstrap.servers", context.setting("KAFKA_BOOTSTRAP"))
      .option("assign", s"""{"$topic": [${ranges.map(_.partition).mkString(", ")}]}""")
      .option("startingOffsets", offsets(topic, ranges)(_.from))
      .option("endingOffsets", offsets(topic, ranges)(_.to))
      .option("includeHeaders", "true")
      .load()
      .select($"partition", $"offset", $"key", $"value", version.as("version"))
      .as[(Int, Long, Array[Byte], Array[Byte], String)]

    val outcomes = messages
      .map { case (partition, offset, key, value, version) =>
        TrainRunningMessage.parse(version, value) match {
          case Right(passing) =>
            val row = TrainRunningRow(
              topicId,
              partition,
              offset,
              asOf,
              version,
              passing.messageId,
              passing.train.toString,
              passing.train.originDepartureDate,
              passing.location.toString,
              passing.eventType,
              passing.actual,
              passing.reportedAt
            )
            (Option(row), None: Option[MessageRejectRow], key, value)
          case Left(problem) =>
            val raw = Option(value).fold("")(new String(_, StandardCharsets.UTF_8))
            val reason = DataError.Reason.INVALID_FIELD.name
            (
              None: Option[TrainRunningRow],
              Option(MessageRejectRow(topicId, partition, offset, asOf, "parse", reason, problem, raw)),
              key,
              value
            )
        }
      }
      .persist()

    val rejects = outcomes.filter(_._2.isDefined)
    val rejected = rejects.count()
    if (rejected > 0) {
      log.warn(s"$rejected messages cannot be read, they go to ${context.args.required("dead_letters")}")
      // First the dead letters: if the job stops in between, they are sent twice rather than never.
      rejects
        .map { case (_, reject, key, value) =>
          val from = s"${reject.get._kafka_partition}/${reject.get._kafka_offset}"
          (
            key,
            value,
            Seq(
              Header("error", reject.get.detail.getBytes("UTF-8")),
              Header("source-offset", from.getBytes("UTF-8"))
            )
          )
        }
        .toDF("key", "value", "headers")
        .write
        .format("kafka")
        .option("kafka.bootstrap.servers", context.setting("KAFKA_BOOTSTRAP"))
        .option("topic", context.args.required("dead_letters"))
        .option("includeHeaders", "true")
        .save()
      Tables.TrainRunningRejects.insertNew(rejects.flatMap(_._2.toList).toDF(), Tables.MessageKey :+ "stage")
    }
    val rows = outcomes.flatMap(_._1.toList)
    Tables.TrainRunning.insertNew(rows.toDF(), Tables.MessageKey)
    val dates = rows.select($"service_date").distinct().as[LocalDate].collect().toSeq
    val good = rows.count()
    outcomes.unpersist()

    val watermark = JsonNodeFactory.instance.objectNode().put("topic_id", topicId)
    val next = watermark.putObject("next_offsets")
    ranges.foreach(range => next.put(range.partition.toString, range.to))
    JobResult(good + rejected, good, rejected, affectedDates = dates, details = Map("watermark" -> watermark))
  }

  private val version: Column =
    expr("cast(element_at(filter(headers, h -> h.key = 'schema-version'), 1).value as string)")

  private def offsets(topic: String, ranges: Seq[Range])(which: Range => Long): String =
    s"""{"$topic": {${ranges.map(range => s""""${range.partition}": ${which(range)}""").mkString(", ")}}}"""

  /** What is in the topic beyond the watermark.
    *
    * @throws IllegalStateException
    *   if the topic ends before the watermark. Then the broker has lost messages, and new ones will get
    *   offsets that we believe to have read. Going on would lose them without a sound
    */
  private def newMessages(context: JobContext, topic: String): (String, Seq[Range]) = {
    val settings = new Properties()
    settings.put("bootstrap.servers", context.setting("KAFKA_BOOTSTRAP"))
    settings.put("default.api.timeout.ms", "30000")
    val admin = Admin.create(settings)
    try {
      val description = admin.describeTopics(List(topic).asJava).allTopicNames().get().get(topic)
      val partitions =
        description.partitions().asScala.map(info => new TopicPartition(topic, info.partition)).toSeq
      def ask(spec: OffsetSpec): Map[Int, Long] =
        admin
          .listOffsets(partitions.map(_ -> spec).toMap.asJava)
          .all()
          .get()
          .asScala
          .map { case (partition, info) =>
            partition.partition -> info.offset
          }
          .toMap
      val (oldest, end) = (ask(OffsetSpec.earliest()), ask(OffsetSpec.latest()))

      val topicId = description.topicId.toString
      val watermark = context.args.params.path("watermark")
      // Offsets of a topic that has been deleted and created again mean nothing for the new one.
      val known =
        if (watermark.path("topic_id").asText == topicId) watermark.path("next_offsets")
        else JsonNodeFactory.instance.objectNode()
      topicId -> partitions
        .map { partition =>
          val number = partition.partition
          val next = known.path(number.toString).asLong(0)
          if (next > end(number))
            throw new IllegalStateException(
              s"$partition ends at offset ${end(number)}, but we have read up to $next: the broker has lost messages"
            )
          val from = math.max(next, oldest(number))
          if (next > 0 && from > next)
            log.error(s"$partition: messages $next to ${from - 1} have expired before we have read them")
          Range(number, from, math.min(end(number), from + MostMessages))
        }
        .sortBy(_.partition)
    } finally admin.close()
  }
}

/** Trains at timing points, planned against actual: `silver.train_running`.
  *
  * Parameter: `affected_dates`, from the job before. These days are worked out again from all their messages.
  * So are days whose timetable came after the trains; `replanned` in the result names them.
  */
object TrainRunningSilver extends SparkJob {

  override val name = "train-running-silver"

  /** More than this within one leg is news for somebody (plan, ry11). */
  private val SuddenDelaySeconds = 20 * 60

  private val MostAnomalies = 20

  override def run(context: JobContext): JobResult = {
    val replanned = plannedMeanwhile(context.spark).sorted
    if (replanned.nonEmpty)
      log.info(s"the timetable of ${replanned.mkString(", ")} has come after its trains")
    val result = rebuild(context, (context.args.dates("affected_dates") ++ replanned).distinct.sorted)
    val days = JsonNodeFactory.instance.arrayNode()
    replanned.foreach(day => days.add(day.toString))
    result.copy(details = result.details + ("replanned" -> days))
  }

  /** Some days from all their messages. */
  private[jobs] def rebuild(context: JobContext, dates: Seq[LocalDate]): JobResult = {
    val spark = context.spark
    import spark.implicits._
    val messages = Tables.TrainRunning.read(spark)
    val schedule = Tables.ScheduleEffective.read(spark)
    val onDates = $"service_date".isin(dates: _*)

    val codes = context.reference
      .crosswalk(spark)
      .collect { case (("TAF", code), place) => (code, place.locationId) }
      .toSeq
      .toDF("location_code", "location_id")
    val located = messages.where(onDates).join(broadcast(codes), Seq("location_code"), "left").persist()
    val lost = located.where($"location_id".isNull)
    Tables.TrainRunningRejects.insertNew(
      lost.select(
        Tables.MessageKey.map(col) ++ Seq(
          $"_ingested_at",
          lit(name).as("stage"),
          lit("UNRESOLVED_LOCATION").as("reason_code"),
          concat(lit("TAF "), $"location_code").as("detail"),
          $"message_id".as("raw")
        ): _*
      ),
      Tables.MessageKey :+ "stage"
    )
    val passings = compare(located.where($"location_id".isNotNull), schedule.where(onDates)).persist()
    // What can surprise somebody: messages of this run, and trains that had no plan until now, and so no delay either.
    // Pinned with a checkpoint before the table is written. A cache would not do: Spark refreshes it with the table.
    val withoutPlan = Tables.TrainPassing.read(spark).where($"planned_ts".isNull)
    val news = messages
      .where($"_ingested_at" === lit(context.args.asOf))
      .select("train_uid", "actual_ts")
      .union(withoutPlan.select("train_uid", "actual_ts"))
      .distinct()
      .localCheckpoint()
    Tables.TrainPassing.replaceWhere(passings, onDates)
    val (in, rejected, out) = (located.count(), lost.count(), passings.count())
    val anomalies = JsonNodeFactory.instance.arrayNode()
    suddenDelays(passings)
      .join(news, Seq("train_uid", "actual_ts"), "left_semi")
      .orderBy($"jump_s".desc)
      .limit(MostAnomalies)
      .select("train_uid", "location_id", "jump_s")
      .as[(String, Int, Long)]
      .collect()
      .foreach { case (train, location, jump) =>
        anomalies.addObject().put("train_uid", train).put("location_id", location).put("minutes", jump / 60)
      }
    located.unpersist()
    passings.unpersist()
    JobResult(in, out, rejected, affectedDates = dates, details = Map("anomalies" -> anomalies))
  }

  /** Days with trains that had no plan when we last looked, but have one now: the timetable came after the
    * train.
    */
  private[jobs] def plannedMeanwhile(spark: SparkSession): Seq[LocalDate] = {
    import spark.implicits._
    val withoutPlan = Tables.TrainPassing
      .read(spark)
      .where($"planned_ts".isNull)
      .select("train_uid", "service_date")
      .distinct()
      .as[(String, LocalDate)]
      .collect()
      .toSeq
    // Nearly always there are none, and then nobody has to look at the timetable.
    if (withoutPlan.isEmpty) Nil
    else {
      val schedule = Tables.ScheduleEffective.read(spark).select("train_uid").distinct()
      withoutPlan
        .toDF("train_uid", "service_date")
        .join(schedule, "train_uid")
        .select("service_date")
        .distinct()
        .as[LocalDate]
        .collect()
        .toSeq
    }
  }

  /** One row per train, place and kind of event, next to its plan. */
  private[jobs] def compare(messages: DataFrame, schedule: DataFrame): DataFrame = {
    val same = Window
      .partitionBy("train_uid", "location_id", "event_type")
      .orderBy(col("reported_at").desc, col("message_id"))
    val plan = schedule.select(
      col("train_uid"),
      col("location_id"),
      col("seq"),
      col("planned_arrival_ts"),
      col("planned_departure_ts")
    )
    messages
      .withColumn("copy", row_number().over(same))
      .where(col("copy") === 1)
      .join(plan, Seq("train_uid", "location_id"), "left")
      .withColumn(
        "planned_ts",
        when(col("event_type") === "ARRIVAL", col("planned_arrival_ts"))
          .otherwise(col("planned_departure_ts"))
      )
      .withColumn(
        "delay_s",
        when(
          col("event_type") =!= "CANCELLED",
          col("actual_ts").cast("long") - col("planned_ts").cast("long")
        )
      )
  }

  /** Where a train lost much time since the timing point before. */
  private[jobs] def suddenDelays(passings: DataFrame): DataFrame = {
    val along = Window.partitionBy("train_uid").orderBy(col("seq"), col("actual_ts"))
    passings
      .where(col("delay_s").isNotNull)
      .withColumn("jump_s", col("delay_s") - coalesce(lag("delay_s", 1).over(along), lit(0L)))
      .where(col("jump_s") > SuddenDelaySeconds)
  }
}
