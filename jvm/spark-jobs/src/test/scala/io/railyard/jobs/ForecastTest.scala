package io.railyard.jobs

import java.time.{Duration, Instant}

import io.railyard.planner.{Handling, Leg}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/** Single wagons between terminal 4, the yards 1 and 2, and terminal 5. */
class ForecastTest extends AnyFunSuite with Matchers {

  private def at(clock: String): Instant = Instant.parse(s"2026-03-27T$clock:00Z")
  private val now = at("10:00")
  private def leg(train: String, from: Int, to: Int, departs: String, arrives: String) =
    Leg(train, from, to, at(departs), at(arrives))

  private val timetable = Seq(
    leg("A", 4, 1, "08:00", "11:00"),
    leg("B", 1, 2, "14:00", "16:00"),
    leg("B2", 1, 2, "18:00", "20:00"),
    leg("C", 2, 5, "19:00", "21:00"),
    leg("C2", 2, 5, "23:00", "23:50")
  )
  private val hour = Handling(Duration.ofMinutes(60), Duration.ofMinutes(60))

  private def forecast(wagon: WagonOnItsWay, running: Seq[Leg] = timetable): WagonEtaRow =
    new Forecast(now, running, timetable, Map(1 -> hour, 2 -> hour), 40).of(Seq(wagon)).head

  private def late(train: String, minutes: Long): Seq[Leg] = timetable.map { leg =>
    if (leg.train != train) leg
    else
      leg.copy(
        departs = leg.departs.plusSeconds(minutes * 60),
        arrives = leg.arrives.plusSeconds(minutes * 60)
      )
  }

  private val onTheTrain = WagonOnItsWay("1", "CN1", 5, 4, "DEPARTED", at("08:00"), Some("A"), None)
  private def inYard(state: String, since: String) =
    WagonOnItsWay("1", "CN1", 5, 1, state, at(since), None, Some(at("07:00")))

  test("a wagon on a train that is on time") {
    val row = forecast(onTheTrain)
    row.eta_ts shouldBe Some(at("21:00"))
    row.planned_eta_ts shouldBe row.eta_ts
    row.next_train_uid shouldBe Some("B")
    row.next_departure_ts shouldBe Some(at("14:00"))
    row.changes shouldBe Some(2)
    row.slack_min shouldBe Some(60) // ready at 12:00 for a train that is made up at 13:00
    (row.at_risk, row.confidence) shouldBe ((false, "MEDIUM"))
  }

  test("the train is late: first the connection is tight, then it is lost") {
    val tight = forecast(onTheTrain, late("A", 50))
    (tight.risk_reason, tight.eta_ts, tight.slack_min) shouldBe
      ((Some("TIGHT_CONNECTION"), Some(at("21:00")), Some(10L)))
    tight.confidence shouldBe "LOW"
    val lost = forecast(onTheTrain, late("A", 61))
    (lost.risk_reason, lost.eta_ts, lost.planned_eta_ts) shouldBe
      ((Some("MISSED_CONNECTION"), Some(at("23:50")), Some(at("21:00"))))
    lost.next_train_uid shouldBe Some("B2")
  }

  test("a cancelled train is a lost connection too") {
    forecast(onTheTrain, timetable.filterNot(_.train == "B")).risk_reason shouldBe Some("MISSED_CONNECTION")
  }

  test("a wagon on the last train of its way") {
    val row = forecast(onTheTrain.copy(destination_id = 1))
    (row.eta_ts, row.next_train_uid, row.changes, row.confidence) shouldBe
      ((Some(at("11:00")), None, Some(0), "HIGH"))
  }

  test("what a wagon in a yard still needs depends on how far it is") {
    forecast(inYard("ARRIVED", "07:00").copy(arrived_at = Some(at("09:30")))).next_train_uid shouldBe Some(
      "B"
    )
    forecast(inYard("CLASSIFIED", "08:00")).slack_min shouldBe Some(
      60
    ) // only the change in the next yard counts
    forecast(inYard("INSPECTED", "09:59")).next_train_uid shouldBe Some("B")
    // After a minute on the hump it is too late for a train that is made up already
    val soon = timetable :+ leg("soon", 1, 2, "10:30", "12:00")
    forecast(inYard("CLASSIFIED", "08:00"), soon).next_train_uid shouldBe Some("B")
  }

  test("a damaged wagon stays for days") {
    val nextDays = timetable ++ timetable.map(leg =>
      leg.copy(
        train = leg.train + "+2",
        departs = leg.departs.plusSeconds(172800),
        arrives = leg.arrives.plusSeconds(172800)
      )
    )
    val row =
      new Forecast(now, nextDays, nextDays, Map(1 -> hour, 2 -> hour), 40)
        .of(Seq(inYard("BAD_ORDERED", "08:00")))
        .head
    row.next_train_uid shouldBe Some("B+2")
    (row.risk_reason, row.confidence) shouldBe ((Some("BAD_ORDER"), "LOW"))
  }

  test("no way there, and a train that nobody knows") {
    val lost = Seq(
      forecast(inYard("CLASSIFIED", "08:00").copy(destination_id = 9)),
      forecast(onTheTrain.copy(train_uid = Some("X")))
    )
    lost.foreach { row =>
      (row.eta_ts, row.changes, row.risk_reason) shouldBe ((None, None, Some("NO_ROUTE")))
    }
  }

  test("a place that nobody has measured works at the usual speed") {
    new Forecast(now, timetable, timetable, Map.empty, 40).of(Seq(onTheTrain)).head.slack_min shouldBe Some(
      60
    )
  }

  test("first ready, first served: who finds no room takes the next train") {
    val early = inYard("CLASSIFIED", "08:00")
    val wagons = Seq(
      early.copy(wagon_no = "3", since = at("09:30")),
      early.copy(wagon_no = "1"),
      onTheTrain.copy(wagon_no = "2")
    )
    val rows = new Forecast(now, timetable, timetable, Map(1 -> hour, 2 -> hour), 1)
      .of(wagons)
      .map(row => row.wagon_no -> row)
      .toMap
    rows("1").next_train_uid shouldBe Some("B")
    rows("3").next_train_uid shouldBe Some("B2")
    (rows("3").risk_reason, rows("3").eta_ts, rows("3").planned_eta_ts) shouldBe
      ((Some("NO_ROOM"), Some(at("23:50")), Some(at("21:00"))))
    rows("2").risk_reason shouldBe Some("NO_ROUTE") // it comes last, and after B2 there is nothing
  }
}
