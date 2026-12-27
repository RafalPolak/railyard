package io.railyard.jobs

import java.time.{Duration, Instant, ZoneOffset}

import scala.jdk.CollectionConverters._

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import io.railyard.planner.{Handling, Leg}
import io.railyard.spark.{JobContext, JobResult, LakeTable, NoNewData, SparkJob}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

/** When will each loaded wagon arrive: `gold.wagon_eta`, as a draft on the branch of this run.
  *
  * There are two clocks. `at` is the moment of the forecast: nothing that was reported later is used.
  * `known_at` is the state of the lake: every table is read as it was then. Both are normally the time of the
  * run, so running it again next week, when the lake knows much more, gives the same forecast. With `at` in
  * the past one can ask how good a forecast would have been.
  */
object WagonEta extends SparkJob {

  override val name = "wagon-eta-gold"

  /** A wagon that has not moved for so long is lost, or its papers are wrong. */
  private val Forgotten = Duration.ofDays(30)

  /** How far ahead to look for trains. */
  private val HorizonDays = 10L

  /** Below this many visits a yard is not known well enough. */
  private val EnoughVisits = 20

  override def run(context: JobContext): JobResult = {
    val spark = context.spark
    import spark.implicits._
    val at = moment(context, "at")
    val knownAt = moment(context, "known_at")
    val lake = new Pinned(spark, knownAt)
    val today = at.atZone(ZoneOffset.UTC).toLocalDate
    val ahead = $"service_date".between(today.minusDays(3), today.plusDays(HorizonDays))

    val places = context.reference
      .table(spark, "ref.locations")
      .where("active")
      .select("location_id", "kind")
      .as[(Int, String)]
      .collect()
      .toMap
    val events = lake
      .read(Tables.WagonEvent)
      .where($"event_ts" <= at && $"reported_ts" <= at && $"event_ts" >= at.minus(Forgotten))
      .persist()
    val timetable = lake.read(Tables.ScheduleEffective).where(ahead).persist()
    val passings = lake.read(Tables.TrainPassing).where(ahead && $"reported_at" <= at)
    val notes =
      lake.read(Tables.Consignment).where($"released_at" <= at && $"released_at" >= at.minus(Forgotten))

    val wagons = onTheirWay(notes, events).persist()
    val count = wagons.count()
    if (count == 0) throw new NoNewData(s"no loaded wagon is on its way at $at")

    val promised = legs(timetable, places)
    val running = asTheyRun(promised, passings)
    // On the driver, because the wagons compete for the same trains. A few thousand of them take a second or two.
    val forecast = new Forecast(at, running, promised, handling(events, timetable, places), capacity(events))
    val forecasts = forecast.of(wagons.as[WagonOnItsWay].collect().toSeq)
    val risks = forecasts.flatMap(_.risk_reason).groupMapReduce(identity)(_ => 1)(_ + _).toSeq.sorted
    log.info(s"at $at, with the lake of $knownAt: ${forecasts.size} wagons, ${running.size} rides of trains")
    log.info(s"${risks.map(_._2).sum} wagons at risk ${risks.mkString(" ")}")
    val rows = forecasts.toDF().persist()

    Tables.WagonEta.draft(context.args.branch, rows, $"as_of" === at)
    val news = newlyAtRisk(rows, lake.read(Tables.WagonEta).where($"as_of" < at))
    val result = JobResult(
      rowsIn = count,
      rowsOut = rows.count(),
      affectedDates = Seq(today),
      details =
        Map("new_at_risk" -> new ObjectMapper().readTree(news.toJSON.collect().mkString("[", ",", "]"))) ++
          Map(
            "snapshots" -> new ObjectMapper()
              .valueToTree[JsonNode](lake.snapshots.asJava)
          )
    )
    Seq(events, timetable, wagons, rows).foreach(_.unpersist())
    result
  }

  private def moment(context: JobContext, name: String): Instant =
    Option(context.args.params.path(name).asText(""))
      .filter(_.nonEmpty)
      .fold(context.args.asOf)(Instant.parse(_))

  /** All tables as they were at the same moment, and which snapshots these are. */
  private final class Pinned(spark: SparkSession, moment: Instant) {
    val snapshots = scala.collection.mutable.Map.empty[String, String]

    def read(table: LakeTable): DataFrame = {
      val snapshot = table.snapshotAt(spark, moment)
      snapshots(table.name) = snapshot.fold("none")(_.toString)
      table.readSnapshot(spark, snapshot)
    }
  }

  /** Every wagon whose last consignment note is not fulfilled, with the last that was heard of it since. */
  private[jobs] def onTheirWay(notes: DataFrame, events: DataFrame): DataFrame = {
    val newest = Window.partitionBy("wagon_no").orderBy(col("released_at").desc, col("consignment_no").desc)
    val current = notes
      .where(col("destination_id").isNotNull && col("origin_id").isNotNull)
      .withColumn("age", row_number().over(newest))
      .where(col("age") === 1)
      .select("wagon_no", "consignment_no", "origin_id", "destination_id", "released_at")
    val life = Window.partitionBy("wagon_no").orderBy(col("event_ts"), YardGold.orderOfLife)
    val since = current
      .join(events, Seq("wagon_no"), "left")
      .withColumn("counts", col("event_ts") >= col("released_at"))
      .withColumn(
        "there",
        col("counts") && col("location_id") === col("destination_id") &&
          col("event_type").isin("ARRIVED", "DELIVERED")
      )
      .withColumn(
        "arrival",
        last(when(col("event_type") === "ARRIVED", col("event_ts")), ignoreNulls = true).over(life)
      )
      .withColumn(
        "arrival_place",
        last(when(col("event_type") === "ARRIVED", col("location_id")), ignoreNulls = true).over(life)
      )
      .withColumn(
        "rank",
        row_number().over(
          Window
            .partitionBy("wagon_no")
            .orderBy(col("counts").desc_nulls_last, col("event_ts").desc, YardGold.orderOfLife.desc)
        )
      )
      .withColumn("fulfilled", max(coalesce(col("there"), lit(false))).over(Window.partitionBy("wagon_no")))
      .where(col("rank") === 1 && !col("fulfilled"))
    val heard = coalesce(col("counts"), lit(false))
    val onTrain = heard && col("event_type").isin("ASSEMBLED", "DEPARTED")
    since.select(
      col("wagon_no"),
      col("consignment_no"),
      col("destination_id"),
      when(heard, col("location_id")).otherwise(col("origin_id")).as("location_id"),
      when(heard, col("event_type")).otherwise("RELEASED").as("state"),
      when(heard, col("event_ts")).otherwise(col("released_at")).as("since"),
      when(onTrain, col("train_uid")).as("train_uid"),
      when(
        heard && col("arrival_place") === col("location_id") && col("arrival") >= col("released_at"),
        col("arrival")
      ).as("arrived_at")
    )
  }

  /** The timetable, cut into rides between places where wagons can change trains. */
  private[jobs] def legs(timetable: DataFrame, places: Map[Int, String]): Seq[Leg] = {
    val spark = timetable.sparkSession
    import spark.implicits._
    timetable
      .select("train_uid", "seq", "location_id", "planned_arrival_ts", "planned_departure_ts")
      .as[(String, Int, Int, Option[Instant], Option[Instant])]
      .collect()
      .toSeq
      .filter(stop => places.get(stop._3).exists(Set("YARD", "TERMINAL")))
      .groupBy(_._1)
      .toSeq
      .flatMap { case (train, stops) =>
        val inOrder = stops.sortBy(_._2)
        inOrder.zip(inOrder.tail).collect {
          case ((_, _, from, _, Some(departs)), (_, _, to, Some(arrives), _)) =>
            Leg(train, from, to, departs, arrives)
        }
      }
  }

  /** Whoever is late stays as late as when it was last seen. Whoever is cancelled does not run. */
  private[jobs] def asTheyRun(promised: Seq[Leg], passings: DataFrame): Seq[Leg] = {
    val spark = passings.sparkSession
    import spark.implicits._
    val last = Window.partitionBy("train_uid").orderBy(col("actual_ts").desc, col("seq").desc)
    val seen = passings
      .withColumn("age", row_number().over(last))
      .where($"age" === 1)
      .select($"train_uid", $"event_type" === "CANCELLED", coalesce($"delay_s", lit(0L)))
      .as[(String, Boolean, Long)]
      .collect()
      .map(row => row._1 -> ((row._2, row._3)))
      .toMap
    promised.flatMap { leg =>
      seen.get(leg.train) match {
        case Some((true, _))      => None
        case Some((false, delay)) =>
          Some(leg.copy(departs = leg.departs.plusSeconds(delay), arrives = leg.arrives.plusSeconds(delay)))
        case None => Some(leg)
      }
    }
  }

  /** How long the yards take, learned from what they have done lately and not from what they say. */
  private[jobs] def handling(
      events: DataFrame,
      timetable: DataFrame,
      places: Map[Int, String]
  ): Map[Int, Handling] = {
    val spark = events.sparkSession
    import spark.implicits._
    val minutes = (from: String, to: String) => (col(to).cast("long") - col(from).cast("long")) / 60
    val sorted = YardGold
      .visitsOf(events, places.keys.toSeq.toDF("location_id"))
      .where(!$"arrival_inferred" && !$"bad_order" && $"classified_at".isNotNull)
      .groupBy("location_id")
      .agg(count(lit(1)).as("n"), percentile(minutes("arrived_at", "classified_at"), lit(0.5)).as("minutes"))
      .where($"n" >= EnoughVisits)
      .select("location_id", "minutes")
      .as[(Int, Double)]
      .collect()
      .toMap
    val madeUp = events
      .where($"event_type" === "ASSEMBLED")
      .join(
        timetable.select("train_uid", "location_id", "planned_departure_ts"),
        Seq("train_uid", "location_id")
      )
      .groupBy("location_id")
      .agg(
        count(lit(1)).as("n"),
        percentile(minutes("event_ts", "planned_departure_ts"), lit(0.5)).as("minutes")
      )
      .where($"n" >= EnoughVisits)
      .select("location_id", "minutes")
      .as[(Int, Double)]
      .collect()
      .toMap
    places.collect { case (place, kind @ ("YARD" | "TERMINAL")) =>
      val usual =
        if (kind == "YARD") Forecast.Usual else Handling(Duration.ofMinutes(20), Duration.ofMinutes(30))
      place -> Handling(
        sorted.get(place).fold(usual.process)(m => Duration.ofMinutes(m.round)),
        madeUp.get(place).fold(usual.cutoff)(m => Duration.ofMinutes(m.round))
      )
    }
  }

  /** Nobody tells us how long a train may be. The longest that we have seen is a good guess. */
  private[jobs] def capacity(events: DataFrame): Int = {
    val spark = events.sparkSession
    import spark.implicits._
    val trains = events
      .where($"event_type" === "ASSEMBLED")
      .groupBy("train_uid")
      .agg(countDistinct("wagon_no").as("wagons"))
    val (seen, longest) = trains.agg(count(lit(1)), coalesce(max("wagons"), lit(0L))).as[(Long, Long)].head()
    if (seen >= EnoughVisits) longest.toInt else Int.MaxValue
  }

  /** Wagons that were not at risk in the forecast before this one, those with the longest delay first. */
  private def newlyAtRisk(rows: DataFrame, before: DataFrame): DataFrame = {
    val previous = before.where(col("as_of") === before.select(max("as_of")).head().get(0)).where("at_risk")
    rows
      .where("at_risk")
      .join(
        previous.select("consignment_no", "risk_reason"),
        Seq("consignment_no", "risk_reason"),
        "left_anti"
      )
      .orderBy(
        coalesce(col("eta_ts").cast("long") - col("planned_eta_ts").cast("long"), lit(Long.MaxValue)).desc,
        col("wagon_no")
      )
      .limit(50)
      .select(
        "wagon_no",
        "consignment_no",
        "location_id",
        "destination_id",
        "risk_reason",
        "eta_ts",
        "planned_eta_ts"
      )
  }
}
