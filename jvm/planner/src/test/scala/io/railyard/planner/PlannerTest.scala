package io.railyard.planner

import java.time.{Duration, Instant}

import org.scalacheck.{Gen, Shrink}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks

class PlannerTest extends AnyFunSuite with Matchers with ScalaCheckPropertyChecks {

  private val Midnight = Instant.parse("2026-03-27T00:00:00Z")
  private def at(minute: Int): Instant = Midnight.plusSeconds(minute * 60L)
  private def handling(process: Int, cutoff: Int) =
    Handling(Duration.ofMinutes(process.toLong), Duration.ofMinutes(cutoff.toLong))
  private def leg(train: String, from: Int, to: Int, departs: Int, arrives: Int) =
    Leg(train, from, to, at(departs), at(arrives))

  /** An hour to sort wagons, and trains are made up half an hour before they leave. */
  private def plan(legs: Leg*)(from: Int, ready: Int, to: Int): Option[Seq[String]] =
    new Planner(legs, _ => handling(60, 30)).route(from, at(ready), to).map(_.trains)

  test("the first train that a wagon can still catch") {
    val trains = Seq(leg("early", 1, 2, 100, 200), leg("late", 1, 2, 130, 230))
    plan(trains: _*)(1, 70, 2) shouldBe Some(Seq("early"))
    plan(trains: _*)(1, 71, 2) shouldBe Some(Seq("late"))
    plan(trains: _*)(1, 101, 2) shouldBe None
  }

  test("a fast train that leaves later wins") {
    plan(leg("slow", 1, 2, 100, 400), leg("fast", 1, 2, 150, 300))(1, 0, 2) shouldBe Some(Seq("fast"))
  }

  test("a change takes the time to sort the wagon and to make up the next train") {
    val first = leg("a", 1, 2, 100, 200)
    plan(first, leg("b", 2, 3, 290, 400))(1, 0, 3) shouldBe Some(Seq("a", "b"))
    plan(first, leg("b", 2, 3, 289, 400))(1, 0, 3) shouldBe None
  }

  test("a wagon that stays on its train needs no time at all") {
    val through = Seq(leg("a", 1, 2, 100, 200), leg("a", 2, 3, 205, 300))
    val route = new Planner(through, _ => handling(60, 30)).route(1, at(0), 3).get
    route.legs shouldBe through
    route.trains shouldBe Seq("a")
    route.arrival shouldBe at(300)
  }

  test("getting on a train on its way, and another train that arrives between its legs") {
    val legs = Seq(
      leg("a", 1, 2, 100, 200),
      leg("x", 1, 9, 110, 120),
      leg("a", 2, 3, 400, 500),
      leg("b", 4, 2, 50, 150)
    )
    plan(legs: _*)(4, 0, 3) shouldBe Some(Seq("b", "a"))
  }

  test("a full train takes nobody on, but those who are on it stay") {
    val through = Seq(leg("a", 1, 2, 100, 200), leg("a", 2, 3, 205, 300), leg("b", 1, 3, 150, 400))
    def route(full: Leg => Boolean) =
      new Planner(through, _ => handling(60, 30)).route(1, at(0), 3, !full(_)).map(_.trains)
    route(_ == through.head) shouldBe Some(Seq("b"))
    route(_ == through(1)) shouldBe Some(Seq("a"))
    route(_ => true) shouldBe None
  }

  test("nobody asks for the way to where a wagon is, and no train arrives before it leaves") {
    an[IllegalArgumentException] should be thrownBy plan()(1, 0, 1)
    an[IllegalArgumentException] should be thrownBy leg("back in time", 1, 2, 100, 100)
  }

  // --- Thousands of small random networks -------------------------------------------------------

  private val places = 1 to 5
  private val train: Gen[Seq[(Int, Int, Int, Int)]] = for {
    stops <- Gen.choose(2, 4).flatMap(Gen.pick(_, places)).flatMap(some => Gen.const(some.toSeq))
    order <- Gen.long.map(seed => new scala.util.Random(seed).shuffle(stops))
    start <- Gen.choose(0, 300)
    runs <- Gen.listOfN(order.size - 1, Gen.choose(1, 60))
    halts <- Gen.listOfN(order.size - 1, Gen.choose(0, 20))
  } yield order
    .zip(order.tail)
    .zip(runs.zip(halts))
    .foldLeft((start, Vector.empty[(Int, Int, Int, Int)])) { case ((now, legs), ((from, to), (run, halt))) =>
      (now + run + halt, legs :+ ((from, to, now, now + run)))
    }
    ._2

  private val worlds: Gen[World] = for {
    trains <- Gen.choose(0, 14).flatMap(Gen.listOfN(_, train))
    process <- Gen.listOfN(places.size, Gen.choose(0, 40))
    cutoff <- Gen.listOfN(places.size, Gen.choose(0, 20))
    ready <- Gen.choose(0, 200)
  } yield World(
    trains.zipWithIndex.flatMap { case (legs, n) =>
      legs.map { case (f, t, d, a) => leg(s"T$n", f, t, d, a) }
    },
    places.zip(process.zip(cutoff).map { case (p, c) => handling(p, c) }).toMap,
    at(ready)
  )

  implicit private val noShrink: Shrink[World] = Shrink.shrinkAny
  implicit override val generatorDrivenConfig: PropertyCheckConfiguration =
    PropertyCheckConfiguration(minSuccessful = 4000)

  /** The answer without any cleverness: use every leg that can be used, in any order, until nothing changes.
    */
  private def oracle(world: World): Option[Instant] = {
    var reached = Map(
      1 -> world.ready.plus(world.processes(1).cutoff)
    ) // place to the earliest departure it can catch
    var used = Set.empty[Leg]
    var changed = true
    while (changed) {
      val more = world.legs.reverse.filter { leg =>
        reached.get(leg.from).exists(!_.isAfter(leg.departs)) ||
        used.exists(before => before.train == leg.train && !before.arrives.isAfter(leg.departs))
      }.toSet
      changed = more != used
      used = more
      more.foreach { leg =>
        val there = world.processes(leg.to)
        val catches = leg.arrives.plus(there.process).plus(there.cutoff)
        if (!reached.get(leg.to).exists(!_.isAfter(catches))) reached += leg.to -> catches
      }
    }
    used.filter(_.to == 5).map(_.arrives).minOption
  }

  test("the scan finds what trying everything finds") {
    var found = 0
    forAll(worlds) { world =>
      val arrival = world.arrival()
      arrival shouldBe oracle(world)
      if (arrival.isDefined) found += 1
    }
    found should be > 1000 // or the networks would prove nothing
  }

  test("a route can really be travelled") {
    forAll(worlds) { world =>
      new Planner(world.legs, world.processes).route(1, world.ready, 5).foreach { route =>
        route.legs.head.from shouldBe 1
        route.legs.last.to shouldBe 5
        route.legs.head.departs should be >= world.ready.plus(world.processes(1).cutoff)
        route.legs.zip(route.legs.tail).foreach { case (before, after) =>
          after.from shouldBe before.to
          val there = world.processes(before.to)
          val needed = if (after.train == before.train) Duration.ZERO else there.process.plus(there.cutoff)
          after.departs should be >= before.arrives.plus(needed)
        }
      }
    }
  }

  test("one more train never makes anybody later, and being ready later never makes anybody earlier") {
    forAll(worlds, train) { (world, extra) =>
      val more = world.legs ++ extra.map { case (f, t, d, a) => leg("extra", f, t, d, a) }
      val before = world.arrival()
      before.foreach(arrival => world.arrival(more).get should be <= arrival)
      world.arrival(ready = world.ready.plusSeconds(420)).foreach(later => before.get should be <= later)
    }
  }
}

/** A small network and one wagon in place 1 that wants to go to place 5. */
final case class World(legs: Seq[Leg], processes: Map[Int, Handling], ready: Instant) {
  def arrival(legs: Seq[Leg] = legs, ready: Instant = ready): Option[Instant] =
    new Planner(legs, processes).route(1, ready, 5).map(_.arrival)
}
