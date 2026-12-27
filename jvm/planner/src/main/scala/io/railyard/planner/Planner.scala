package io.railyard.planner

import java.time.{Duration, Instant}

/** A train between two places where wagons can be coupled or uncoupled. A train with several such places has
  * several legs under the same name, and wagons can stay on it.
  */
final case class Leg(train: String, from: Int, to: Int, departs: Instant, arrives: Instant) {
  require(arrives.isAfter(departs), s"$train arrives in $to before it has left $from")
}

/** What a place needs to pass a wagon on.
  *
  * @param process
  *   from the arrival of a wagon until it is ready: inspected, sorted, or loaded
  * @param cutoff
  *   how long before its departure a train is made up. A wagon that is ready later has missed it
  */
final case class Handling(process: Duration, cutoff: Duration)

/** The way of a wagon to its destination, never empty. */
final case class Route(legs: Seq[Leg]) {

  /** When the wagon is at its destination. */
  def arrival: Instant = legs.last.arrives

  /** The trains, each once, in order. */
  def trains: Seq[String] = legs.map(_.train).distinct
}

/** Finds the earliest arrival with the Connection Scan Algorithm (Dibbelt, Pajor, Strasser, Wagner:
  * ''Intriguingly Simple and Fast Transit Routing'', 2013).
  *
  * All legs are sorted once by departure. A query walks through them once: a leg can be used if the wagon is
  * on this train already, or can be at its start in time. No graph and no priority queue, and hundreds of
  * wagons share the same sorted list.
  */
final class Planner(timetable: Iterable[Leg], handling: Int => Handling) extends Serializable {

  import Planner.Arrival

  // The rest of the order only makes the choice between equally good legs repeatable.
  private val legs: Array[Leg] =
    timetable.toArray.sortBy(leg => (leg.departs, leg.arrives, leg.train, leg.from, leg.to))

  /** @param readyAt
    *   when the wagon can be coupled at `from`
    * @param mayBoard
    *   whether a wagon can still get on at the start of this leg, for example because there is room
    * @return
    *   nothing if no train of this timetable leads there. A wagon that is there already needs no route, so do
    *   not ask
    */
  def route(from: Int, readyAt: Instant, to: Int, mayBoard: Leg => Boolean = _ => true): Option[Route] = {
    require(from != to, s"the wagon is in $to already")
    val catches = scala.collection.mutable.Map(from -> readyAt.plus(handling(from).cutoff))
    val arrivals = scala.collection.mutable.Map.empty[Int, Arrival]
    val onBoard = scala.collection.mutable.Map.empty[String, Int]

    var next = firstFrom(catches(from))
    // Once a leg leaves after the best arrival, no later one can be better.
    while (next < legs.length && !arrivals.get(to).exists(best => !legs(next).departs.isBefore(best.at))) {
      val leg = legs(next)
      if (
        !onBoard.contains(leg.train) && catches.get(leg.from).exists(!_.isAfter(leg.departs)) && mayBoard(leg)
      )
        onBoard(leg.train) = next
      for (boarded <- onBoard.get(leg.train) if !arrivals.get(leg.to).exists(!_.at.isAfter(leg.arrives))) {
        arrivals(leg.to) = Arrival(leg.arrives, boarded, next)
        val there = handling(leg.to)
        val catchable = leg.arrives.plus(there.process).plus(there.cutoff)
        if (!catches.get(leg.to).exists(!_.isAfter(catchable))) catches(leg.to) = catchable
      }
      next += 1
    }
    arrivals.get(to).map(_ => Route(trace(from, to, arrivals)))
  }

  /** From the destination back to the start, train by train. */
  private def trace(from: Int, to: Int, arrivals: collection.Map[Int, Arrival]): Seq[Leg] = {
    var way = List.empty[Leg]
    var place = to
    while (place != from) {
      val Arrival(_, boarded, last) = arrivals(place)
      val ride = (boarded to last).map(legs).filter(_.train == legs(last).train)
      way = ride.toList ++ way
      place = legs(boarded).from
    }
    way
  }

  private def firstFrom(moment: Instant): Int = {
    var (low, high) = (0, legs.length)
    while (low < high) {
      val middle = (low + high) / 2
      if (legs(middle).departs.isBefore(moment)) low = middle + 1 else high = middle
    }
    low
  }
}

/** The notes that a query makes on its way through the legs. */
object Planner {

  /** @param boarded
    *   where in the list of legs the wagon has got on this train
    * @param last
    *   the leg that brought it here
    */
  private final case class Arrival(at: Instant, boarded: Int, last: Int)
}
