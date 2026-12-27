package io.railyard.jobs

import java.time.{Instant, LocalDate, ZoneId}

/** From the clock times of a printed timetable to points in time (ADR-0011).
  *
  * Only the departure at the origin is looked up in the calendar. Everything after it is elapsed time: the
  * difference between two printed clocks, corrected for the time zones they hang in, and never negative,
  * because going back means that midnight has passed. Converting each stop by itself would let a night train
  * arrive before it left when the clocks go forward.
  */
object PlannedTimes {

  private val Day = 24 * 60 * 60

  /** Printed seconds after midnight. A stop has an arrival, a departure, or both. */
  final case class Clock(zone: ZoneId, arrival: Option[Int], departure: Option[Int])

  /** The same stop on the time line. */
  final case class Planned(arrival: Option[Instant], departure: Option[Instant])

  /** The times of one train on one day.
    *
    * @param date
    *   the day the train leaves its origin
    */
  def resolve(date: LocalDate, stops: Seq[Clock]): Seq[Planned] = {
    val origin = stops.head
    val leaves =
      origin.departure.getOrElse(throw new IllegalArgumentException("the first stop has no departure"))
    // A time that does not exist moves one hour later; a time that exists twice means the first one.
    val start = date.atStartOfDay.plusSeconds(leaves.toLong).atZone(origin.zone).toInstant

    // Clock readings as if all clocks ran on the standard time of their zone, without date
    def standard(stop: Clock, printed: Int): Long =
      printed.toLong - stop.zone.getRules.getStandardOffset(start).getTotalSeconds

    var previous = standard(origin, leaves)
    var elapsed = 0L
    def advance(stop: Clock, printed: Int): Instant = {
      val now = standard(stop, printed)
      elapsed += Math.floorMod(now - previous, Day)
      previous = now
      start.plusSeconds(elapsed)
    }
    Planned(None, Some(start)) +: stops.tail.map { stop =>
      val arrival = stop.arrival.map(advance(stop, _))
      val departure = stop.departure.map(advance(stop, _))
      Planned(arrival, departure)
    }
  }
}
