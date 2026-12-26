package io.railyard.jobs

import java.time.{LocalDateTime, ZoneOffset}
import scala.jdk.CollectionConverters._

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import io.railyard.spark.{DataQuality, JobContext, JobResult, Lineage, SparkJob}

/** Raw answers of the weather API to `silver.weather_hourly`.
  *
  * Parameter: `work`, a list of answers in the landing zone, each with the location it was asked for.
  */
object WeatherSilver extends SparkJob {

  override val name = "weather-silver"

  override def run(context: JobContext): JobResult = {
    val spark = context.spark
    import spark.implicits._
    Lineage.reads("landing", "weather")
    // One answer per location and hour: no reason to bother executors with a dozen tiny files.
    val rows =
      read(context, context.args.required("work")).required("files").elements().asScala.toSeq.flatMap {
        file =>
          parse(file.required("location_id").asInt, read(context, file.required("uri").asText))
      }
    Tables.Weather.upsert(rows.toDF(), Seq("location_id", "hour_utc"))
    val dates = rows.map(_.hour_utc.atZone(ZoneOffset.UTC).toLocalDate).distinct
    // Checked right here. A second container for a dozen rows, every hour, would be a waste.
    val dataset = Tables.Weather.name
    val checks =
      DataQuality.evaluate(
        dataset,
        rows.toDF(),
        DataQuality.rules(dataset),
        context.reference.table(spark, _)
      )
    JobResult(rowsIn = rows.size.toLong, rowsOut = rows.size.toLong, affectedDates = dates, checks = checks)
  }

  private def read(context: JobContext, uri: String): JsonNode = {
    val stream = context.landing.open(uri)
    try new ObjectMapper().readTree(stream)
    finally stream.close()
  }

  /** Open-Meteo sends one array per variable. They belong together by position. */
  private[jobs] def parse(locationId: Int, answer: JsonNode): Seq[WeatherRow] = {
    val offset = answer.required("utc_offset_seconds").asInt
    require(offset == 0, s"the times of location $locationId are not in UTC but $offset seconds off")
    val hourly = answer.required("hourly")
    val times = hourly.required("time")
    def value(variable: String, hour: Int): Option[Double] = {
      val values = hourly.required(variable)
      require(values.size == times.size, s"$variable has ${values.size} values for ${times.size} hours")
      Option(values.get(hour)).filterNot(_.isNull).map(_.asDouble)
    }
    (0 until times.size).map { hour =>
      WeatherRow(
        location_id = locationId,
        hour_utc = LocalDateTime.parse(times.get(hour).asText).toInstant(ZoneOffset.UTC),
        temperature_c = value("temperature_2m", hour),
        precipitation_mm = value("precipitation", hour),
        snowfall_cm = value("snowfall", hour),
        wind_speed_kmh = value("wind_speed_10m", hour)
      )
    }
  }
}
