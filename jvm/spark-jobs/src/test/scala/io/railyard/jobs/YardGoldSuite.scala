package io.railyard.jobs

import java.time.Instant
import java.time.temporal.ChronoUnit

import io.railyard.jobs.SimulatedFeeds.Clean
import io.railyard.spark.JobResult

/** Yards on their days, compared with what really happened there. */
trait YardGoldSuite extends JobSuite {

  import spark.implicits._

  protected val dates = Seq("2026-03-27", "2026-03-28", "2026-03-29")
  protected val affected = dates.map(date => s""""$date"""").mkString("""{"affected_dates": [""", ", ", "]}")
  protected val tables = """["gold.yard_dwell_daily", "gold.yard_track_occupancy_hourly"]"""

  protected def publish(): JobResult = runWith(Publish, s"""{"tables": $tables}""")

  protected def audit(): JobResult = runWith(DqAudit, s"""{"datasets": $tables}""")

  // --- The truth ------------------------------------------------------------------------------

  protected case class Stay(yard: Int, arrived: Instant, departed: Option[Instant])

  protected val stays = Clean.truth("yard_visits.csv").map { row =>
    Stay(
      row("location_id").toInt,
      Instant.parse(row("arrived_at")),
      Option(row("departed_at")).filter(_.nonEmpty).map(Instant.parse(_))
    )
  }

  protected def start(date: String): Instant = Instant.parse(s"${date}T00:00:00Z")

  /** The same definition as Spark's: linear between the two nearest values. */
  protected def percentile(values: Seq[Double], share: Double): Option[Double] =
    Option.when(values.nonEmpty) {
      val sorted = values.sorted
      val place = share * (sorted.size - 1)
      val (low, high) = (sorted(place.floor.toInt), sorted(place.ceil.toInt))
      low + (high - low) * (place - place.floor)
    }

  protected type Numbers = (Long, Long, Long, Long, Option[Double], Option[Double])

  protected def trueNumbers(yard: Int, date: String): Numbers = {
    val (from, to) = (start(date), start(date).plus(1, ChronoUnit.DAYS))
    val here = stays.filter(_.yard == yard)
    val left = here.filter(_.departed.exists(at => !at.isBefore(from) && at.isBefore(to)))
    val hours = left.map(stay => ChronoUnit.SECONDS.between(stay.arrived, stay.departed.get) / 3600.0)
    def present(at: Instant) =
      here.count(stay => stay.arrived.isBefore(at) && !stay.departed.exists(_.isBefore(at))).toLong
    val in = here.count(stay => !stay.arrived.isBefore(from) && stay.arrived.isBefore(to)).toLong
    (in, left.size.toLong, present(from), present(to), percentile(hours, 0.5), percentile(hours, 0.9))
  }

  protected def numbers: Map[(Int, String), Numbers] = table("gold.yard_dwell_daily")
    .selectExpr(
      "location_id",
      "string(day)",
      "wagons_in",
      "wagons_out",
      "stock_start",
      "stock_end",
      "dwell_p50_h",
      "dwell_p90_h"
    )
    .as[(Int, String, Long, Long, Long, Long, Option[Double], Option[Double])]
    .collect()
    .map(row => (row._1, row._2) -> ((row._3, row._4, row._5, row._6, row._7, row._8)))
    .toMap
}
