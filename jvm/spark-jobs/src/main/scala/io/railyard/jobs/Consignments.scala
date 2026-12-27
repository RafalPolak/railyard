package io.railyard.jobs

import java.time.Instant

import com.fasterxml.jackson.databind.node.JsonNodeFactory
import io.railyard.spark.{DataQuality, JobContext, JobResult, NoNewData, NoPlacesYet, SparkJob}
import org.apache.spark.sql.functions._

/** Where each wagon has to go, from the consignment notes in the legacy database: `silver.consignment`.
  *
  * Parameter: `watermark`, the `updated_at` up to which everything is loaded; missing on the first run. Reads
  * a little before it again, for the same reason as [[FleetExtract]]. The checks run right here, because
  * there is little to check.
  */
object ConsignmentsSilver extends SparkJob {

  override val name = "consignments-silver"

  override def run(context: JobContext): JobResult = {
    val spark = context.spark
    import spark.implicits._
    val known =
      Option(context.args.params.path("watermark").asText("")).filter(_.nonEmpty).map(Instant.parse(_))
    val notes = FleetDatabase.consignments(context, known.map(_.minus(FleetWatermark.Overlap))).persist()
    val newest = notes.select(max("updated_at")).as[Option[Instant]].head()
    if (newest.forall(time => known.exists(!_.isBefore(time))))
      throw new NoNewData("no new consignment notes")

    // No failure and no alarm: the watermark stays, so the next run reads the same notes again.
    val crosswalk =
      try context.reference.crosswalk(spark)
      catch { case notYet: NoPlacesYet => throw new NoNewData(notYet.getMessage) }
    val codes = crosswalk.toSeq
      .collect { case (("TAF", code), place) => (code, place.locationId) }
      .toDF("code", "id")
    val rows = notes
      .join(broadcast(codes.toDF("origin_code", "origin_id")), Seq("origin_code"), "left")
      .join(broadcast(codes.toDF("destination_code", "destination_id")), Seq("destination_code"), "left")
      .persist()
    Tables.Consignment.upsert(rows, Seq("consignment_no"))

    val dataset = Tables.Consignment.name
    val checks =
      DataQuality.evaluate(
        dataset,
        rows,
        DataQuality.rules(dataset),
        context.reference.table(spark, _).where("active")
      )
    val count = rows.count()
    log.info(s"$count notes, written since ${known.fold("the beginning")(_.toString)} up to ${newest.get}")
    rows.unpersist()
    notes.unpersist()
    val watermark = JsonNodeFactory.instance.textNode(newest.get.toString)
    JobResult(rowsIn = count, rowsOut = count, checks = checks, details = Map("watermark" -> watermark))
  }
}
