package io.railyard.jobs

import java.nio.charset.StandardCharsets
import java.time.{Instant, LocalDate}
import java.util.Properties
import scala.jdk.CollectionConverters._

import com.fasterxml.jackson.databind.ObjectMapper
import io.github.embeddedkafka.{EmbeddedKafka, EmbeddedKafkaConfig}
import io.railyard.jobs.SimulatedFeeds.{Clean, Harsh}
import io.railyard.sim.feed.FeedItem
import io.railyard.spark.{JobResult, NoNewData}
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerRecord}
import org.apache.kafka.common.serialization.{ByteArraySerializer, StringSerializer}
import org.scalatest.BeforeAndAfterAll

/** From a real Kafka broker to `silver.train_running`, compared with what really happened. */
class TrainRunningTest extends JobSuite with BeforeAndAfterAll {

  import spark.implicits._

  private lazy val broker = EmbeddedKafka.start()(EmbeddedKafkaConfig(kafkaPort = 0, zooKeeperPort = 0))
  private lazy val address = s"localhost:${broker.config.kafkaPort}"
  private lazy val producer: KafkaProducer[String, Array[Byte]] = {
    val properties = new Properties()
    properties.put("bootstrap.servers", address)
    new KafkaProducer(properties, new StringSerializer(), new ByteArraySerializer())
  }
  private val DeadLetters = "dead"

  override protected def settings: Map[String, String] = Map("KAFKA_BOOTSTRAP" -> address)

  override protected def afterAll(): Unit = {
    producer.close()
    EmbeddedKafka.stop()
    super.afterAll()
  }

  private def create(topic: String, partitions: Int): Unit = {
    implicit val config: EmbeddedKafkaConfig = EmbeddedKafkaConfig(kafkaPort = broker.config.kafkaPort)
    EmbeddedKafka.createCustomTopic(topic, partitions = partitions)
    ()
  }

  private def send(topic: String, messages: Seq[FeedItem.Message]): Unit = {
    messages.foreach { message =>
      val record = new ProducerRecord[String, Array[Byte]](topic, message.key, message.value)
      record.headers.add("schema-version", message.schemaVersion.toString.getBytes(StandardCharsets.US_ASCII))
      producer.send(record)
    }
    producer.flush()
  }

  /** One run of ry11. Without a watermark it reads from the start. */
  private def load(topic: String, watermark: Option[String] = None): (JobResult, JobResult) = {
    val known = watermark.fold("")(text => s""", "watermark": $text""")
    val stream = runWith(TrainRunningStream, s"""{"topic": "$topic", "dead_letters": "$DeadLetters"$known}""")
    (stream, silver(stream.affectedDates: _*))
  }

  private def silver(dates: LocalDate*): JobResult = silverAt(asOf, dates)

  /** A run some minutes later. For it, the messages that are in bronze already are no longer new. */
  private def nextRun(dates: LocalDate*): JobResult = silverAt(asOf.plusSeconds(600), dates)

  private def silverAt(time: Instant, dates: Seq[LocalDate]): JobResult = {
    val some = context()
    val params = s"""{"affected_dates": [${dates.map(date => s""""$date"""").mkString(", ")}]}"""
    attempt(
      TrainRunningSilver,
      some.copy(args = some.args.copy(asOf = time, params = new ObjectMapper().readTree(params)))
    )
  }

  private type Passing = (String, Int, String, Option[Instant], Instant, Option[Long])

  private def passings: Set[Passing] = table("silver.train_running")
    .select("train_uid", "location_id", "event_type", "planned_ts", "actual_ts", "delay_s")
    .as[Passing]
    .collect()
    .toSet

  private val truth: Set[Passing] = Clean
    .truth("train_running.csv")
    .map { row =>
      val cancelled = row("event_type") == "CANCELLED"
      (
        row("train_uid"),
        row("location_id").toInt,
        row("event_type"),
        Option(Instant.parse(row("planned_ts"))),
        Instant.parse(row("actual_ts")),
        Option.when(!cancelled)(row("delay_s").toLong)
      )
    }
    .toSet

  test("duplicates, wrong order and poison do not change what happened") {
    ingest(Clean, "timetables", Clean.of("timetables"))
    create("harsh", 6)
    create(DeadLetters, 1)
    val (some, rest) = Harsh.messages.splitAt(300)
    send("harsh", some)
    val (first, _) = load("harsh")
    val watermark = first.details("watermark").toString
    send("harsh", rest)
    val (second, result) = load("harsh", Some(watermark))
    passings shouldBe truth

    first.rowsIn + second.rowsIn shouldBe Harsh.messages.size
    val poison = Harsh.truth("faults.csv").count(_("fault") == "POISON_MESSAGE")
    first.rowsRejected + second.rowsRejected shouldBe poison
    table("bronze.train_running_rejects").where("detail = 'not JSON'").count() shouldBe poison
    val dead = spark.read
      .format("kafka")
      .option("kafka.bootstrap.servers", address)
      .option("subscribe", DeadLetters)
      .option("includeHeaders", "true")
      .load()
    // A repeated run sends its dead letters again. By their origin, everybody can tell.
    dead.selectExpr("cast(headers[1].value as string)").distinct().count() shouldBe poison
    dead.selectExpr("cast(headers[0].value as string)").distinct().as[String].collect().toSeq shouldBe Seq(
      "not JSON"
    )

    // Sudden delays are reported once: by the run that brought the message
    val jumps = result.details("anomalies").elements().asScala.toSeq
    jumps should not be empty
    jumps.foreach(_.get("minutes").asLong should be >= 20L)
    nextRun(LocalDate.parse("2026-03-27")).details("anomalies").size shouldBe 0

    val work = Clean.workList(Clean.files.take(1))
    val audit = runWith(DqAudit, s"""{"work": "$work", "datasets": ["silver.train_running"]}""")
    audit.checks.filterNot(_.passed) shouldBe empty

    // A run that failed before its watermark was stored is repeated
    val before = (content("silver.train_running"), content("bronze.train_running"))
    load("harsh", Some(watermark))
    (content("silver.train_running"), content("bronze.train_running")) shouldBe before
    val done = second.details("watermark").toString
    (the[NoNewData] thrownBy load("harsh", Some(done))).getMessage shouldBe "no new messages in harsh"

    // The same offsets of another topic are other messages
    val other = done.replaceAll(""""topic_id":"[^"]*"""", """"topic_id":"another"""")
    load("harsh", Some(other))._1.rowsIn shouldBe Harsh.messages.size
  }

  test("trains can run before their timetable arrives, and sudden delays are reported when it does") {
    create("early", 1)
    send("early", Clean.messages)
    val (stream, early) = load("early")
    early.details("anomalies").size shouldBe 0
    early.details("replanned").size shouldBe 0
    passings.flatMap(_._4) shouldBe empty
    val watermark = stream.details("watermark").toString
    a[NoNewData] should be thrownBy load("early", Some(watermark))

    ingest(Clean, "timetables", Clean.of("timetables"))
    // No new messages, but the DAG has to go on to silver
    val quiet = runWith(
      TrainRunningStream,
      s"""{"topic": "early", "dead_letters": "$DeadLetters", "watermark": $watermark}"""
    )
    (quiet.rowsIn, quiet.affectedDates, quiet.details("watermark").toString) shouldBe ((0, Nil, watermark))
    val result = nextRun()
    result.affectedDates.map(_.toString) shouldBe Seq("2026-03-27", "2026-03-28", "2026-03-29")
    passings shouldBe truth
    result.details("anomalies").size should be > 0
    result.details("replanned").toString shouldBe """["2026-03-27","2026-03-28","2026-03-29"]"""

    // Once is enough
    nextRun(result.affectedDates: _*).details("anomalies").size shouldBe 0
    nextRun().affectedDates shouldBe Nil
    a[NoNewData] should be thrownBy load("early", Some(watermark))
  }

  test("a message without any content is a dead letter like any other") {
    create("empty", 1)
    producer.send(new ProducerRecord[String, Array[Byte]]("empty", "60100/2026-03-28", null))
    producer.flush()
    val stream = runWith(TrainRunningStream, s"""{"topic": "empty", "dead_letters": "$DeadLetters"}""")
    (stream.rowsOut, stream.rowsRejected) shouldBe ((0L, 1L))
    val topic = stream.details("watermark").get("topic_id").asText
    val reject = table("bronze.train_running_rejects").where($"_topic_id" === topic)
    reject.select("detail", "raw").as[(String, String)].collect().toSeq shouldBe Seq(("empty", ""))
  }

  test("a topic that has lost messages stops us, because its offsets do not mean the same any more") {
    val watermark = runWith(TrainRunningStream, s"""{"topic": "empty", "dead_letters": "$DeadLetters"}""")
      .details("watermark")
      .toString
    val ahead = watermark.replaceAll(""""0":\d+""", """"0":500""")
    val problem = the[IllegalStateException] thrownBy load("empty", Some(ahead))
    problem.getMessage should include("the broker has lost messages")
  }

  // --- Messages -------------------------------------------------------------------------------

  private val v1 =
    """{"message_id":"m1","train_number":"60100","origin_departure_date":"2026-03-28","location":"XA10010",
    "event_type":"ARRIVAL","event_ts":"2026-03-29T00:59:30Z","reported_at":"2026-03-29T00:59:33Z"}"""
  private val v2 =
    v1.replace("\"XA10010\"", """{"country":"XA","code":"10010"}""").replace("event_ts", "actual_ts")

  private def parse(version: String, text: String) =
    TrainRunningMessage.parse(version, text.getBytes(StandardCharsets.UTF_8))

  test("both versions of a message mean the same") {
    parse("1", v1).isRight shouldBe true
    parse("1", v1) shouldBe parse("2", v2)
    parse("2", v2.replace("{\"message_id\"", "{\"speed\":80,\"message_id\"")) shouldBe parse("2", v2)
  }

  test("the simulator speaks both versions, and we understand each message") {
    val drift = new SimulatedFeeds("none", "schema_drift")
    drift.messages.map(_.schemaVersion).toSet shouldBe Set(1, 2)
    drift.messages
      .map(m => TrainRunningMessage.parse(m.schemaVersion.toString, m.value))
      .filter(_.isLeft) shouldBe empty
  }

  test("a bad message says what is wrong with it") {
    parse("1", v2) shouldBe Left("location is missing")
    parse("2", v1).left.map(_.contains("missing")) shouldBe Left(true)
    parse("3", v2) shouldBe Left("unknown schema version 3")
    parse(null, v2) shouldBe Left("unknown schema version null")
    parse("2", v2.replace("ARRIVAL", "LANDING")).left.map(_.contains("unknown event LANDING")) shouldBe Left(
      true
    )
    parse("2", "{\"message_id\"") shouldBe Left("not JSON")
    TrainRunningMessage.parse("2", null) shouldBe Left("empty")
    parse("2", v2.replace("60100", "6")).left.map(_.contains("4 to 8 digits")) shouldBe Left(true)
  }

  test("a message from a place that nobody knows is set aside") {
    val atlantis = TrainRunningRow(
      "t",
      0,
      0,
      asOf,
      "1",
      "m1",
      "60100/2026-03-28",
      LocalDate.parse("2026-03-28"),
      "XX99999",
      "PASS",
      asOf,
      asOf
    )
    Tables.TrainRunning.insertNew(Seq(atlantis).toDF(), Tables.MessageKey)
    val result = silver(LocalDate.parse("2026-03-28"))
    (result.rowsOut, result.rowsRejected) shouldBe ((0L, 1L))
    table("bronze.train_running_rejects").select("detail").as[String].head() shouldBe "TAF XX99999"
  }
}
