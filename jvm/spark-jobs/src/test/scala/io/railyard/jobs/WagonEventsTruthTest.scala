package io.railyard.jobs

import java.time.{Duration, Instant, LocalDate}

import io.railyard.jobs.SimulatedFeeds.{Clean, Harsh}

/** Wagon events from files to silver, compared with what really happened. */
class WagonEventsTruthTest extends JobSuite {

  import spark.implicits._

  private type Event = (String, String, Int, Instant, Option[String], Option[Int])

  private def events: Set[Event] = table("silver.wagon_event")
    .select("wagon_no", "event_type", "location_id", "event_ts", "train_uid", "track")
    .as[Event]
    .collect()
    .toSet

  private val trueEvents: Set[Event] = Clean
    .truth("wagon_events.csv")
    .map { row =>
      (
        row("wagon_no"),
        row("event_type"),
        row("location_id").toInt,
        Instant.parse(row("event_ts")),
        Option(row("train_uid")).filter(_.nonEmpty),
        row("track").toIntOption
      )
    }
    .toSet

  test("without faults, silver holds exactly the events that happened") {
    val results = ingest(Clean, "wagon_events", Clean.of("wagon_events"))
    val (bronze, silver) = (results.head, results.last)
    bronze.rowsRejected shouldBe 0
    silver.rowsRejected shouldBe 0
    // Two partners report the events of Eastfield Yard, so there are more reports than events
    bronze.rowsIn should be > trueEvents.size.toLong
    events shouldBe trueEvents
    table("silver.wagon_event")
      .groupBy("reporters")
      .count()
      .as[(Long, Long)]
      .collect()
      .toMap
      .keySet shouldBe Set(1L, 2L)
    silver.affectedDates should contain allOf (
      LocalDate.parse("2026-03-27"),
      LocalDate.parse("2026-03-28"),
      LocalDate.parse("2026-03-29")
    )
  }

  test("with every kind of fault, only what nobody reported properly is missing") {
    val results = ingest(Harsh, "wagon_events", Harsh.of("wagon_events"))
    val (bronze, silver) = (results.head, results.last)
    silver.rowsRejected should be > 500L
    bronze.rowsOut shouldBe silver.rowsIn

    // An event that only partner B reported properly has B's clock, up to 90 seconds off
    def blurred(all: Set[Event]): Map[(String, String, Int), Seq[Instant]] =
      all.groupMap(event => (event._1, event._2, event._3))(_._4).view.mapValues(_.toSeq.sorted).toMap
    val (found, truth) = (blurred(events), blurred(trueEvents))
    def near(at: Instant, candidates: Seq[Instant]): Boolean =
      candidates.exists(other => Duration.between(at, other).abs.toSeconds <= 90)

    val invented = for {
      (key, times) <- found.toSeq; at <- times if !near(at, truth.getOrElse(key, Nil))
    } yield (key, at)
    invented shouldBe empty

    val spoiled = Harsh
      .truth("faults.csv")
      .filter(row => Set("INVALID_CHECK_DIGIT", "UNKNOWN_LOCATION", "LATE").contains(row("fault")))
      .map(_("subject"))
      .toSet
    val missing =
      for {
        (key, times) <- truth.toSeq; at <- times if !near(at, found.getOrElse(key, Nil))
      } yield s"${key._1} ${key._2} $at"
    missing should not be empty
    missing.filterNot(spoiled.contains) shouldBe empty
    missing.size.toDouble / trueEvents.size should be < 0.04

    table("bronze.wagon_events_rejects")
      .select("reason_code")
      .distinct()
      .as[String]
      .collect()
      .toSet should contain allOf (
      "INVALID_WAGON_NUMBER",
      "UNRESOLVED_LOCATION"
    )
  }

  test("the order and the number of deliveries make no difference") {
    ingest(Harsh, "wagon_events", Harsh.of("wagon_events"))
    val atOnce = content("silver.wagon_event")
    beforeEach()
    val (some, others) = Harsh.of("wagon_events").reverse.zipWithIndex.partition(_._2 % 3 == 0)
    ingest(Harsh, "wagon_events", others.map(_._1))
    ingest(Harsh, "wagon_events", some.map(_._1))
    content("silver.wagon_event") shouldBe atOnce
    val bronze = content("bronze.wagon_events").size
    ingest(Harsh, "wagon_events", others.map(_._1))
    content("silver.wagon_event") shouldBe atOnce
    content("bronze.wagon_events") should have size bronze.toLong
  }
}
