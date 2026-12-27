package io.railyard.jobs

import java.time.{Duration, Instant}

import scala.collection.mutable

import io.railyard.planner.{Handling, Leg, Planner}

/** Where a wagon with a consignment note is, as far as anybody has told us.
  *
  * @param state
  *   the kind of its last event, RELEASED if there is none since it was handed over
  * @param since
  *   when that happened
  * @param arrived_at
  *   when it came to the yard where it is, if it is in one
  */
final case class WagonOnItsWay(
    wagon_no: String,
    consignment_no: String,
    destination_id: Int,
    location_id: Int,
    state: String,
    since: Instant,
    train_uid: Option[String],
    arrived_at: Option[Instant]
)

/** When will the wagons arrive, and is something about to go wrong? Pure: everything it knows is in its
  * parameters.
  *
  * It plans each wagon three times: with the trains as they should run, with the trains as they do run, and
  * as they do run but with only so many wagons per train. Comparing the arrivals tells what goes wrong: a
  * lost connection, or no room.
  *
  * @param now
  *   the moment of the forecast
  * @param running
  *   the trains as we expect them to run, without those that are cancelled
  * @param promised
  *   the trains of the timetable
  * @param capacity
  *   wagons per train
  */
final class Forecast(
    now: Instant,
    running: Seq[Leg],
    promised: Seq[Leg],
    handling: Map[Int, Handling],
    capacity: Int
) {

  import Forecast._

  private final class Trains(legs: Seq[Leg]) {
    private val planner = new Planner(legs, at)
    private val byStart = legs.map(leg => (leg.train, leg.from) -> leg).toMap

    /** The ride of a wagon that is on a train. */
    def ride(wagon: WagonOnItsWay): Option[Leg] =
      wagon.train_uid.flatMap(train => byStart.get((train, wagon.location_id)))

    /** A train that was made up before now has left without this wagon, even if it should have been on it. */
    def route(wagon: WagonOnItsWay, stand: Stand, hasRoom: Leg => Boolean = _ => true): Option[Seq[Leg]] =
      planner.route(stand.place, latest(stand.ready, now), wagon.destination_id, hasRoom).map(_.legs)

    /** The arrival if the wagon had the trains for itself. */
    def arrival(wagon: WagonOnItsWay): Option[Instant] = start(wagon, this).flatMap {
      case (Some(ride), None) => Some(ride.arrives)
      case (_, stand)         => stand.flatMap(route(wagon, _)).map(_.last.arrives)
    }
  }

  private val expected = new Trains(running)
  private val onPaper = new Trains(promised)

  private def at(place: Int): Handling = handling.getOrElse(place, Usual)

  /** The ride that a wagon is on, and where and when it can be coupled next. No stand if the ride ends at its
    * destination, and nothing at all if nobody knows its train.
    */
  private def start(wagon: WagonOnItsWay, trains: Trains): Option[(Option[Leg], Option[Stand])] =
    if (wagon.train_uid.isEmpty) Some((None, Some(Stand(wagon.location_id, readyAt(wagon)))))
    else trains.ride(wagon).map(ride => (Some(ride), after(ride, wagon)))

  private def after(ride: Leg, wagon: WagonOnItsWay): Option[Stand] =
    Option.when(ride.to != wagon.destination_id)(Stand(ride.to, ride.arrives.plus(at(ride.to).process)))

  private def readyAt(wagon: WagonOnItsWay): Instant = wagon.state match {
    case "BAD_ORDERED" => latest(wagon.since.plus(TypicalRepair), now.plus(at(wagon.location_id).process))
    case "INSPECTED" | "HUMPED" => wagon.since.plus(AfterInspection)
    case "CLASSIFIED"           => wagon.since
    case _                      => wagon.arrived_at.getOrElse(wagon.since).plus(at(wagon.location_id).process)
  }

  /** The way of every wagon, when all of them compete for the places on the trains: first ready, first
    * served.
    */
  private def waysOf(wagons: Seq[WagonOnItsWay]): Map[String, Way] = {
    val load = mutable.Map.empty[(String, Int), Int].withDefaultValue(0)
    val ways = mutable.Map.empty[String, Way]
    // The next request for a place on a train, whoever makes it. The number only breaks ties.
    val requests = mutable.PriorityQueue.empty(
      Ordering
        .by[(Stand, WagonOnItsWay), (Instant, String)] { case (stand, wagon) =>
          (stand.ready, wagon.wagon_no)
        }
        .reverse
    )
    for (wagon <- wagons; (ride, stand) <- start(wagon, expected)) {
      ways(wagon.wagon_no) = Way(ride.toSeq, stand.map(_.ready), complete = stand.isEmpty)
      stand.foreach(place => requests.enqueue(place -> wagon))
    }
    while (requests.nonEmpty) {
      val (stand, wagon) = requests.dequeue()
      expected.route(wagon, stand, leg => load((leg.train, leg.from)) < capacity).foreach { route =>
        // Only the first train is booked. Who gets a place on the next one is decided when the wagon is there.
        val first = route.takeWhile(_.train == route.head.train)
        first.foreach(leg => load((leg.train, leg.from)) += 1)
        val next = after(first.last, wagon)
        val way = ways(wagon.wagon_no)
        ways(wagon.wagon_no) = way.copy(legs = way.legs ++ first, complete = next.isEmpty)
        next.foreach(place => requests.enqueue(place -> wagon))
      }
    }
    ways.toMap
  }

  /** One row per wagon, also for those that no train leads to their destination. */
  def of(wagons: Seq[WagonOnItsWay]): Seq[WagonEtaRow] = {
    val ways = waysOf(wagons)
    wagons.map(wagon => row(wagon, ways.get(wagon.wagon_no).filter(_.complete)))
  }

  private def row(wagon: WagonOnItsWay, way: Option[Way]): WagonEtaRow = {
    val eta = way.map(_.legs.last.arrives)
    val promisedEta = onPaper.arrival(wagon)
    def isLost(arrival: Option[Instant]) =
      promisedEta.exists(promised => arrival.forall(promised.plus(LostConnection).isBefore))
    val slack = way.flatMap(tightest)
    val risk =
      if (wagon.state == "BAD_ORDERED") Some("BAD_ORDER")
      else if (eta.isEmpty) Some("NO_ROUTE")
      else if (isLost(expected.arrival(wagon))) Some("MISSED_CONNECTION")
      else if (isLost(eta)) Some("NO_ROOM")
      else if (slack.exists(_.compareTo(Tight) < 0)) Some("TIGHT_CONNECTION")
      else None
    val onwards = way.map(_.legs.filterNot(leg => wagon.train_uid.contains(leg.train)))
    val changes = way.map(_.legs.map(_.train).distinct.size - 1)
    WagonEtaRow(
      as_of = now,
      wagon_no = wagon.wagon_no,
      consignment_no = wagon.consignment_no,
      destination_id = wagon.destination_id,
      location_id = wagon.location_id,
      state = wagon.state,
      train_uid = wagon.train_uid,
      next_train_uid = onwards.flatMap(_.headOption).map(_.train),
      next_departure_ts = onwards.flatMap(_.headOption).map(_.departs),
      changes = changes,
      eta_ts = eta,
      planned_eta_ts = promisedEta,
      slack_min = slack.map(_.toMinutes),
      confidence = risk match {
        case Some("BAD_ORDER" | "NO_ROUTE" | "TIGHT_CONNECTION") => "LOW"
        case None
            if changes
              .contains(0) || (changes.contains(1) && slack.forall(_.compareTo(LostConnection) >= 0)) =>
          "HIGH"
        case _ => "MEDIUM"
      },
      at_risk = risk.isDefined,
      risk_reason = risk
    )
  }

  /** How much later the wagon could be ready without missing a train, at the tightest of its changes. A wagon
    * that is ready now cannot be late for its first train.
    */
  private def tightest(way: Way): Option[Duration] = {
    val changes = way.legs.zip(way.legs.drop(1)).collect {
      case (before, next) if before.train != next.train => (before.arrives.plus(at(before.to).process), next)
    }
    val first = way.ready
      .filter(ready => ready.isAfter(now) && changes.size < way.legs.map(_.train).distinct.size)
      .map(ready => (ready, way.legs.head))
      .filterNot { case (ready, leg) => ready.isAfter(leg.departs) }
    (first ++ changes).map { case (ready, leg) =>
      Duration.between(ready, leg.departs.minus(at(leg.from).cutoff))
    }.minOption
  }
}

/** What the forecast assumes where the past does not tell. */
object Forecast {

  /** Where a wagon stands, and from when on it can be coupled. */
  private final case class Stand(place: Int, ready: Instant)

  /** @param ready
    *   when it can be coupled for the first time
    * @param complete
    *   whether the way leads to the destination
    */
  private final case class Way(legs: Seq[Leg], ready: Option[Instant], complete: Boolean)

  /** For places that we have not seen working yet. */
  val Usual: Handling = Handling(process = Duration.ofMinutes(60), cutoff = Duration.ofMinutes(60))
  private val AfterInspection = Duration.ofMinutes(10)
  private val TypicalRepair = Duration.ofDays(2)

  /** Trains between the same places are hours apart, so a wagon that is an hour late has missed one. */
  private val LostConnection = Duration.ofMinutes(60)
  private val Tight = Duration.ofMinutes(15)

  private def latest(one: Instant, other: Instant): Instant = if (one.isAfter(other)) one else other
}
