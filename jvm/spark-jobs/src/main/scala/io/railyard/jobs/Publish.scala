package io.railyard.jobs

import scala.jdk.CollectionConverters._

import io.railyard.spark.{JobContext, JobResult, LakeTable, SparkJob}

/** Shows the drafts of this run to everybody (ADR-0008).
  *
  * Parameter: `tables`. They are published one after the other, which is not one transaction. But the audit
  * has passed for all of them before the first one moves, and a retry publishes the rest. A retry that finds
  * nothing left to publish is a success and not "no new data": what comes after it may not have happened yet.
  */
object Publish extends SparkJob {

  override val name = "publish"

  override def run(context: JobContext): JobResult = {
    val tables = GoldTables.named(context)
    val published = tables.filter(_.publish(context.spark, context.args.branch))
    JobResult(
      rowsIn = tables.size.toLong,
      rowsOut = published.size.toLong,
      affectedDates = context.args.dates("affected_dates")
    )
  }
}

/** What the jobs behind the gold tables need to know about them. */
private[jobs] object GoldTables {

  /** The column that says to which day a row belongs. */
  val DayOf: Map[String, String] = Map(
    Tables.YardDay.name -> "day",
    Tables.TrackHour.name -> "hour_utc",
    Tables.Train.name -> "service_date",
    Tables.OtpDay.name -> "service_date",
    Tables.DelayCause.name -> "service_date",
    Tables.DelayDay.name -> "service_date",
    Tables.WagonEta.name -> "as_of"
  )

  /** Tables that grow with every run although only the newest rows matter: their mart has nothing else. */
  val NewestOnly: Set[String] = Set(Tables.WagonEta.name)

  /** The tables in the parameter `tables`. A typo is an error and not an empty result. */
  def named(context: JobContext): Seq[LakeTable] =
    context.args.params.required("tables").elements().asScala.map(_.asText).toSeq.map { name =>
      Tables.Gold
        .find(_.name == name)
        .getOrElse(throw new IllegalArgumentException(s"$name is not a gold table"))
    }
}
