package io.railyard.jobs

import java.time.{Duration, Instant, LocalDate, LocalTime, ZoneId}

import io.railyard.jobs.PlannedTimes.{Clock, Planned}
import org.scalacheck.Gen
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks

class PlannedTimesTest extends AnyFunSuite with Matchers with ScalaCheckPropertyChecks {

  private val warsaw = ZoneId.of("Europe/Warsaw")
  private val vilnius = ZoneId.of("Europe/Vilnius")
  private val winter = LocalDate.of(2026, 1, 15)
  private val forward = LocalDate.of(2026, 3, 29)
  private val back = LocalDate.of(2026, 10, 25)

  private def at(time: String): Option[Int] = Some(LocalTime.parse(time).toSecondOfDay)
  private def from(zone: ZoneId, time: String) = Clock(zone, None, at(time))
  private def to(zone: ZoneId, time: String) = Clock(zone, at(time), None)
  private def utc(time: String) = Some(Instant.parse(time))

  test("a train that arrives after midnight arrives the next day") {
    PlannedTimes.resolve(winter, Seq(from(warsaw, "23:50"), to(warsaw, "00:20:30"))) shouldBe Seq(
      Planned(None, utc("2026-01-15T22:50:00Z")),
      Planned(utc("2026-01-15T23:20:30Z"), None)
    )
  }

  test("a train that goes west can arrive before it left, by the clock, without a day passing") {
    val times =
      PlannedTimes.resolve(winter, Seq(from(vilnius, "10:00"), Clock(warsaw, at("09:14"), at("09:40"))))
    times.last shouldBe Planned(utc("2026-01-15T08:14:00Z"), utc("2026-01-15T08:40:00Z"))
  }

  test("a train under way when the clocks go forward keeps its running time") {
    // The printed 02:50 does not exist on this day, and 03:10 comes 20 minutes later, not before
    val times = PlannedTimes.resolve(
      forward,
      Seq(from(warsaw, "01:30"), Clock(warsaw, at("02:50"), at("03:10")), to(warsaw, "04:00"))
    )
    times.map(_.arrival) shouldBe Seq(None, utc("2026-03-29T01:50:00Z"), utc("2026-03-29T03:00:00Z"))
    times(1).departure shouldBe utc("2026-03-29T02:10:00Z")
  }

  test("a departure in the skipped hour is an hour later, one in the repeated hour is the first") {
    PlannedTimes.resolve(forward, Seq(from(warsaw, "02:30"))).head.departure shouldBe utc(
      "2026-03-29T01:30:00Z"
    )
    PlannedTimes.resolve(back, Seq(from(warsaw, "02:30"))).head.departure shouldBe utc("2026-10-25T00:30:00Z")
  }

  test("a train has to leave its origin") {
    an[IllegalArgumentException] should be thrownBy PlannedTimes.resolve(winter, Seq(to(warsaw, "10:00")))
  }

  test("for any train, day and pair of zones the elapsed times survive printing and reading") {
    val zones = Gen.oneOf(warsaw, vilnius, ZoneId.of("Europe/London"))
    val legs = Gen.nonEmptyListOf(Gen.zip(zones, Gen.choose(1, 23 * 3600)))
    val days = Gen.choose(0, 800).map(day => LocalDate.of(2025, 1, 1).plusDays(day.toLong))
    forAll(days, zones, Gen.choose(0, 86399), legs) { (day, origin, departure, legs) =>
      // A printing office that knows only winter time
      val offset = (zone: ZoneId) =>
        zone.getRules.getStandardOffset(Instant.parse("2026-01-01T00:00:00Z")).getTotalSeconds
      val elapsed = legs.map(_._2).scanLeft(0)(_ + _).tail
      val clocks = legs.map(_._1).zip(elapsed).map { case (zone, seconds) =>
        Clock(zone, Some(Math.floorMod(departure - offset(origin) + seconds + offset(zone), 86400)), None)
      }
      val times = PlannedTimes.resolve(day, Clock(origin, None, Some(departure)) +: clocks)
      times.tail.map(time =>
        Duration.between(times.head.departure.get, time.arrival.get).toSeconds
      ) shouldBe elapsed.map(_.toLong)
    }
  }
}
