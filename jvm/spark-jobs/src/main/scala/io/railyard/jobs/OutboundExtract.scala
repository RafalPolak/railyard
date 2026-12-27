package io.railyard.jobs

import java.nio.charset.StandardCharsets
import java.time.Instant

import com.fasterxml.jackson.databind.node.JsonNodeFactory
import io.railyard.spark.{JobContext, JobResult, SparkJob}
import org.apache.spark.sql.{Column, DataFrame, Row}
import org.apache.spark.sql.functions._

/** What a partner gets to read about its own wagons (ry18): `movements.csv`, `etas.csv` and `dwell.xml`.
  *
  * Parameters: `partner`, the code of a railway undertaking, `from` and `to`, and `target`, the folder to
  * write to. Whose wagon it is depends on who kept it at the time of each event, not on who keeps it today.
  * The same parameters on the same data give the same bytes.
  */
object OutboundExtract extends SparkJob {

  override val name = "outbound-extract"

  override def run(context: JobContext): JobResult = {
    val spark = context.spark
    val partner = context.args.required("partner")
    val (from, to) =
      (Instant.parse(context.args.required("from")), Instant.parse(context.args.required("to")))
    val target = context.args.required("target")

    val codes = context.reference
      .table(spark, "ref.location_xref")
      .where("active AND code_system = 'TAF'")
      .select("location_id", "code")
      .persist()
    val keepers = Tables.WagonDim
      .read(spark)
      .where(col("keeper_code") === partner && !col("is_deleted"))
      .select("wagon_no", "valid_from", "valid_to")
    def theirs(rows: DataFrame, when: Column): DataFrame = rows
      .join(keepers, Seq("wagon_no"))
      .where(when >= col("valid_from") && (col("valid_to").isNull || when < col("valid_to")))
      .drop("valid_from", "valid_to")

    val period = col("event_ts") >= from && col("event_ts") < to
    val movements = theirs(Tables.WagonEvent.read(spark).where(period), col("event_ts"))
      .join(broadcast(codes), Seq("location_id"))
      .orderBy(col("event_ts"), col("wagon_no"), YardGold.orderOfLife)
      .select(
        col("wagon_no"),
        col("event_type"),
        col("code").as("location_code"),
        iso("event_ts"),
        col("train_uid"),
        col("track")
      )

    val forecasts = Tables.WagonEta.read(spark).where(col("as_of") <= to)
    val etas =
      theirs(forecasts.where(col("as_of") === forecasts.select(max("as_of")).head().get(0)), col("as_of"))
        .join(broadcast(codes.withColumnRenamed("location_id", "destination_id")), Seq("destination_id"))
        .orderBy("wagon_no")
        .select(
          col("wagon_no"),
          col("consignment_no"),
          col("code").as("destination_code"),
          iso("as_of"),
          iso("eta_ts"),
          iso("planned_eta_ts"),
          col("confidence"),
          col("risk_reason")
        )

    val yards =
      context.reference.table(spark, "ref.locations").where("active AND kind = 'YARD'").select("location_id")
    val left = YardGold
      .visitsOf(Tables.WagonEvent.read(spark).where(col("event_ts") < to), yards)
      .where(col("departed_at") >= from && col("departed_at") < to)
    val dwell = theirs(left, col("departed_at"))
      .withColumn("hours", (col("departed_at").cast("long") - col("arrived_at").cast("long")) / 3600)
      .join(broadcast(codes), Seq("location_id"))
      .groupBy("code")
      .agg(
        count(lit(1)).as("wagons"),
        round(percentile(col("hours"), lit(0.5)), 2).as("median_h"),
        round(percentile(col("hours"), lit(0.9)), 2).as("p90_h")
      )
      .orderBy("code")

    val files = Seq(
      "movements.csv" -> csv(movements),
      "etas.csv" -> csv(etas),
      "dwell.xml" -> xml(partner, from, to, dwell.collect().toSeq)
    )
    val written = JsonNodeFactory.instance.arrayNode()
    files.foreach { case (file, (text, rows)) =>
      context.landing.write(s"$target/$file", text.getBytes(StandardCharsets.UTF_8))
      written.addObject().put("name", file).put("rows", rows).put("uri", s"$target/$file")
    }
    codes.unpersist()
    log.info(
      s"$partner, $from to $to: ${files.map { case (file, (_, rows)) => s"$file $rows rows" }.mkString(", ")}"
    )
    val rows = files.map(_._2._2).sum
    JobResult(rowsIn = rows, rowsOut = rows, details = Map("files" -> written))
  }

  private def iso(column: String): Column = date_format(col(column), "yyyy-MM-dd'T'HH:mm:ss'Z'").as(column)

  /** RFC 4180. A few thousand rows per day and partner, so there is no need for Spark to write them. */
  private def csv(rows: DataFrame): (String, Long) = {
    def field(value: Any): String = Option(value).fold("") { some =>
      val text = some.toString
      if (text.exists("\",\r\n".contains(_))) "\"" + text.replace("\"", "\"\"") + "\"" else text
    }
    val lines = rows.collect().map(_.toSeq.map(field).mkString(","))
    ((rows.columns.mkString(",") +: lines.toSeq).map(_ + "\r\n").mkString, lines.length.toLong)
  }

  // Codes, numbers and times only, so nothing needs escaping.
  private def xml(partner: String, from: Instant, to: Instant, yards: Seq[Row]): (String, Long) = {
    val lines = yards.map { yard =>
      s"""  <Yard code="${yard.getAs[String]("code")}" wagons="${yard.getAs[Long]("wagons")}" """ +
        s"""medianHours="${yard.getAs[Double]("median_h")}" p90Hours="${yard.getAs[Double]("p90_h")}"/>\n"""
    }
    val open =
      s"""<?xml version="1.0" encoding="UTF-8"?>\n<YardDwell partner="$partner" from="$from" to="$to">\n"""
    (open + lines.mkString + "</YardDwell>\n", yards.size.toLong)
  }
}
