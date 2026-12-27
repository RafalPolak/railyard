package io.railyard.jobs

/** Follows a delay from train to train until it finds what started it.
  *
  * If train C waited for wagons of B, and B was late because it had waited for A, whose locomotive broke
  * down, then the minutes of C belong to the locomotive. If B was late for several reasons, C's minutes are
  * split in the same proportions.
  */
object KnockOn {

  /** A part of the delay of one train at one place, as it was reported.
    *
    * @param cause
    *   what the infrastructure manager has reported, or [[Unattributed]]
    * @param waitedFor
    *   the train that this one waited for, if the cause is a late connection and the train is known
    */
  final case class Part(
      train: String,
      locationId: Int,
      cause: Cause,
      seconds: Double,
      waitedFor: Option[String]
  )

  /** What has happened, and who has to answer for it. */
  final case class Cause(code: String, group: String, party: String)

  /** The same part, or a share of it, with the cause at the start of the chain. */
  final case class Traced(part: Part, root: Cause, seconds: Double)

  val Unattributed: Cause = Cause("", "UNATTRIBUTED", "UNKNOWN")

  /** Longer chains exist, but after five trains nobody would believe the connection any more. */
  private val Deepest = 5

  /** Finds the root causes of all parts.
    *
    * @return
    *   the parts with their root causes. The seconds of each part stay the same in total
    */
  def trace(parts: Seq[Part]): Seq[Traced] = {
    val byTrain = parts.groupBy(_.train)

    // The root causes of the delay of a train, as shares of 1
    def shares(train: String, seen: Set[String]): Seq[(Cause, Double)] = {
      val own = byTrain.getOrElse(train, Nil)
      val total = own.map(_.seconds).sum
      if (total <= 0) Nil
      else {
        own
          .flatMap(part =>
            roots(part, seen + train).map { case (cause, share) => cause -> share * part.seconds / total }
          )
          .groupMapReduce(_._1)(_._2)(_ + _)
          .toSeq
      }
    }

    // Trains that wait for each other in a circle, or chains that are too long, end with the last known cause.
    def roots(part: Part, seen: Set[String]): Seq[(Cause, Double)] =
      part.waitedFor
        .filterNot(seen.contains)
        .filter(_ => seen.size <= Deepest)
        .map(shares(_, seen))
        .filter(_.nonEmpty)
        .getOrElse(Seq(part.cause -> 1.0))

    parts.flatMap { part =>
      roots(part, Set(part.train))
        .sortBy { case (cause, _) => cause.code }
        .map { case (cause, share) => Traced(part, cause, share * part.seconds) }
    }
  }
}
