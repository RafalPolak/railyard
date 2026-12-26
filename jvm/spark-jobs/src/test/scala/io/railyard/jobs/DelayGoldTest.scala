package io.railyard.jobs

import java.sql.Timestamp
import java.time.LocalDate

import io.railyard.jobs.SimulatedFeeds.Clean
import io.railyard.spark.NoNewData

class DelayGoldTest extends DelayGoldSuite {

  import spark.implicits._

  test("punctuality and causes are the true ones") {
    loadSilver(Clean)
    buildAndPublish()

    // --- Punctuality
    val running = Clean.truth("train_running.csv")
    val cancelled = running.filter(_("event_type") == "CANCELLED").map(_("train_uid")).toSet
    val terminus = Clean.truth("trains.csv").map(row => row("train_uid") -> row("terminus_location_id")).toMap
    val delays = running
      .filter(row => row("event_type") == "ARRIVAL" && terminus(row("train_uid")) == row("location_id"))
      .map(row => row("train_uid") -> row("delay_s").toLong)
      .toMap
    val found = table("gold.train_punctuality")
      .select("train_uid", "outcome", "delay_s")
      .as[(String, String, Option[Long])]
      .collect()
      .map(row => row._1 -> ((row._2, row._3)))
      .toMap
    found.keySet shouldBe terminus.keySet
    found.foreach { case (train, (outcome, delay)) =>
      withClue(train) {
        if (cancelled(train)) outcome shouldBe "CANCELLED"
        else (outcome, delay) shouldBe ((if (delays.contains(train)) "RAN" else "UNKNOWN", delays.get(train)))
      }
    }
    val totals = table("gold.train_otp_daily")
      .selectExpr("sum(planned)", "sum(ran)", "sum(cancelled)", "sum(on_time_5)", "sum(on_time_15)")
      .as[(Long, Long, Long, Long, Long)]
      .head()
    totals shouldBe ((
      terminus.size.toLong,
      delays.size.toLong,
      cancelled.size.toLong,
      delays.values.count(_ <= 300).toLong,
      delays.values.count(_ <= 900).toLong
    ))

    // --- Whom did a train wait for?
    // The weekend ends while a train still waits for its connection. Nobody has seen it leave, so nobody can know.
    val seen = running.map(row => (row("train_uid"), row("location_id"))).toSet
    val incidents = Clean
      .truth("delay_incidents.csv")
      .filter(row => seen((row("train_uid"), row("location_id"))))
    val culprits = incidents
      .filter(_("culprit_train_uid").nonEmpty)
      .filter(_("seconds").toInt >= 180)
      .map(row => (row("train_uid"), row("culprit_train_uid")))
      .toSet
    culprits.size should be > 5
    table("gold.delay_cause")
      .where("kind = 'SECONDARY'")
      .select("train_uid", "culprit_train_uid")
      .distinct()
      .as[(String, String)]
      .collect()
      .toSet shouldBe culprits

    // --- Minutes per cause. A late train catches up a little on every leg, so what can be measured at a place is what
    // it lost there minus what it caught up on the way.
    val gained = running
      .filter(_("delay_s").nonEmpty)
      .groupBy(_("train_uid"))
      .toSeq
      .flatMap { case (train, passings) =>
        val along = passings.sortBy(row => (row("stop_seq").toInt, row("actual_ts")))
        val delays = along.map(_("delay_s").toLong)
        along.zip(delays.zip(0L +: delays)).map { case (row, (now, before)) =>
          (train, row("location_id")) -> (now - before).max(0L)
        }
      }
      .groupMapReduce(_._1)(_._2)(_ + _)
    val groups = Clean.reference("delay_codes").map(row => row("cause_code") -> row("cause_group")).toMap
    val expected = incidents
      .filter(_("seconds").toInt >= 180)
      .filter(row => groups(row("cause_code")) != "SECONDARY")
      .groupMap(row => groups(row("cause_code")))(row =>
        (row("seconds").toDouble / 60, gained((row("train_uid"), row("location_id"))) / 60.0)
      )
    val minutes = table("gold.delay_attribution_daily")
      .where("kind = 'PRIMARY' AND cause_group <> 'UNATTRIBUTED'")
      .groupBy("cause_group")
      .agg(org.apache.spark.sql.functions.sum("minutes"))
      .as[(String, Double)]
      .collect()
      .toMap
    minutes.keySet shouldBe expected.keySet
    minutes.foreach { case (group, sum) =>
      withClue(group) {
        sum shouldBe expected(group).map(_._2).sum +- 1.0
        sum should be <= expected(group).map(_._1).sum + 0.01
      }
    }

    // Chains lead to real causes: hardly a minute stays with "waited for another train"
    table("gold.delay_cause").where("cause_group = 'SECONDARY'").count() shouldBe 0
    table("gold.delay_cause")
      .where("bad_weather IS NOT NULL")
      .count() shouldBe 0 // nobody has loaded any weather

    val once = content("gold.delay_cause")
    buildAndPublish()
    content("gold.delay_cause") shouldBe once
  }

  test("without dates there is nothing to do") {
    an[NoNewData] should be thrownBy runWith(OtpGold, "{}")
    an[NoNewData] should be thrownBy runWith(DelayCauseGold, "{}")
  }

  // --- Single trains --------------------------------------------------------------------------

  private val day = LocalDate.parse("2026-03-27")

  private def passing(location: Int, seq: Int, delay: Long): TrainPassingRow =
    TrainPassingRow(
      "T/2026-03-27",
      day,
      location,
      "PASS",
      Some(seq),
      None,
      asOf.plusSeconds(seq * 60L),
      Some(delay),
      asOf
    )

  test("only lost time counts, not what was made up again") {
    DelayCauseGold
      .segment(Seq(passing(1, 1, 60), passing(2, 2, 300), passing(3, 3, 200), passing(4, 4, 260)).toDF())
      .select("location_id", "gained_s", "train_gained_s")
      .as[(Int, Long, Long)]
      .collect()
      .toSet shouldBe
      Set((1, 60L, 360L), (2, 240L, 360L), (4, 60L, 360L))
  }

  test("two causes at one place share the delay, and what nobody explains stays visible") {
    val gains = DelayCauseGold.segment(Seq(passing(1, 1, 600), passing(2, 2, 700)).toDF())
    def report(seq: Int, minutes: Int, code: String) = DelayFactRow(
      "T/2026-03-27",
      day,
      1,
      seq,
      1,
      minutes,
      code,
      "G",
      "IM",
      Timestamp.from(asOf).toInstant,
      None,
      is_latest = true
    )
    DelayCauseGold
      .allocate(gains, Seq(report(1, 9, "21"), report(2, 3, "12")).toDF())
      .select("location_id", "cause_code", "seconds")
      .as[(Int, String, Double)]
      .collect()
      .toSet shouldBe
      Set((1, "21", 450.0), (1, "12", 150.0), (2, "", 100.0))
    val nothing = DelayCauseGold.allocate(gains, Seq(report(1, 0, "21"), report(2, 0, "12")).toDF())
    nothing.where("location_id = 1").select("seconds").as[Double].collect().toSeq shouldBe Seq(300.0, 300.0)
  }
}
