package io.railyard.jobs

import java.time.{Duration, Instant}

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.JsonNodeFactory
import io.railyard.spark.{JobContext, JobResult, Lineage, NoNewData, SparkJob}
import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

/** The legacy fleet database, as `contracts/tms/schema.sql` describes it. */
private[jobs] object FleetDatabase {

  val Wagon = "wagon"

  /** Table to the columns that it has something to say about, in the words of [[FleetChangeRow]]. */
  private val Tables: Map[String, Map[String, String]] = Map(
    Wagon -> Map(
      "effective_at" -> "changed_at",
      "type_code" -> "type_code",
      "payload_t" -> "CAST(payload_t AS double)"
    ),
    "wagon_keeper" -> Map("effective_at" -> "since", "keeper_code" -> "keeper_code"),
    "maintenance_status" -> Map("effective_at" -> "since", "maintenance_status" -> "status")
  )

  private val Nothing = Map(
    "type_code" -> "CAST(NULL AS string)",
    "payload_t" -> "CAST(NULL AS double)",
    "keeper_code" -> "CAST(NULL AS string)",
    "maintenance_status" -> "CAST(NULL AS string)"
  )

  val names: Seq[String] = Tables.keys.toSeq.sorted

  /** Rows that were written after a point in time. */
  def changes(context: JobContext, table: String, after: Option[Instant]): DataFrame = {
    val columns = (Nothing ++ Tables(table)).map { case (name, expression) => s"$expression AS $name" }
    Lineage.reads("tms", table)
    query(context, s"SELECT * FROM tms.$table ${since(after)}")
      .selectExpr(Seq("wagon_no", "updated_at", s"'$table' AS source_table") ++ columns: _*)
  }

  /** All wagons that the database knows today. */
  def wagonNumbers(context: JobContext): DataFrame = {
    Lineage.reads("tms", Wagon)
    query(context, s"SELECT wagon_no FROM tms.$Wagon")
  }

  /** Consignment notes that were written after a point in time. */
  def consignments(context: JobContext, after: Option[Instant]): DataFrame = {
    Lineage.reads("tms", "consignment")
    query(context, s"SELECT * FROM tms.consignment ${since(after)}")
  }

  private def since(after: Option[Instant]): String =
    after.fold("")(time => s"WHERE updated_at > TIMESTAMP WITH TIME ZONE '${sqlTime(time)}'")

  private def sqlTime(time: Instant): String = time.toString.replace('T', ' ').replace("Z", "+00")

  private def query(context: JobContext, sql: String): DataFrame =
    context.spark.read
      .format("jdbc")
      .option("url", context.setting("TMS_JDBC_URL"))
      .option("user", context.setting("TMS_USER"))
      .option("password", context.setting("TMS_PASSWORD"))
      .option("query", sql)
      .load()
}

/** How far each table has been read, by its `updated_at`. */
private[jobs] object FleetWatermark {

  /** Read again what was written shortly before the watermark. A transaction that was open at that moment
    * commits rows that are older than rows we have seen. Reading twice is harmless, missing is not.
    */
  val Overlap: Duration = Duration.ofMinutes(5)

  /** Up to where a table was read by the last good run, or nothing before the first. */
  def of(context: JobContext, table: String): Option[Instant] =
    Option(context.args.params.path("watermark").get(table)).map(time => Instant.parse(time.asText))

  /** The point from which to read a table, or nothing to read all of it. */
  def readFrom(context: JobContext, table: String): Option[Instant] = of(context, table).map(_.minus(Overlap))
}

/** New and changed rows to `bronze.wagon_master_changes`.
  *
  * Parameter: `watermark`, table name to time; missing on the first run. The result has the next watermark,
  * which the DAG stores once everything behind it has worked.
  */
object FleetExtract extends SparkJob {

  override val name = "fleet-extract"

  override def run(context: JobContext): JobResult = {
    val changes = FleetDatabase.names
      .map(table => FleetDatabase.changes(context, table, FleetWatermark.readFrom(context, table)))
      .reduce(_ unionByName _)
      .withColumn("operation", lit("UPSERT"))
      .withColumn("_ingested_at", lit(context.args.asOf))
      .persist()
    val newest = changes.groupBy("source_table").agg(max("updated_at"), count(lit(1))).collect()
    // The overlap is read every time, so there are nearly always rows. News is a row beyond the watermark, or one in
    // the overlap that was committed late and is not recorded yet.
    val beyond = newest.exists(row =>
      FleetWatermark.of(context, row.getString(0)).forall(_.isBefore(row.getTimestamp(1).toInstant))
    )
    if (!beyond && FleetChanges.unknown(changes).isEmpty)
      throw new NoNewData("nothing has changed in the fleet database")

    FleetChanges.record(changes)
    val watermark = JsonNodeFactory.instance.objectNode()
    FleetDatabase.names.foreach { table =>
      Option(context.args.params.path("watermark").get(table)).foreach(known =>
        watermark.set[JsonNode](table, known)
      )
    }
    newest.foreach(row => watermark.put(row.getString(0), row.getTimestamp(1).toInstant.toString))
    val rows = newest.map(_.getLong(2)).sum
    newest.foreach { row =>
      log.info(
        s"tms.${row.getString(0)}: ${row.getLong(2)} rows, the newest of ${row.getTimestamp(1).toInstant}"
      )
    }
    changes.unpersist()
    JobResult(rowsIn = rows, rowsOut = rows, details = Map("watermark" -> watermark))
  }
}

/** The memory of the fleet: every version of every row that we have ever read. */
private[jobs] object FleetChanges {

  /** A version is the same if it says the same, whenever it was read or written. */
  private val Key = Seq(
    "source_table",
    "wagon_no",
    "operation",
    "effective_at",
    "type_code",
    "payload_t",
    "keeper_code",
    "maintenance_status"
  )

  /** Adds what is not recorded yet. */
  def record(changes: DataFrame): Unit = Tables.FleetChanges.insertNew(changes, Key)

  /** The changes that are not recorded yet. */
  def unknown(changes: DataFrame): DataFrame = {
    val recorded = Tables.FleetChanges.read(changes.sparkSession)
    changes.join(
      recorded,
      Key.map(column => changes(column) <=> recorded(column)).reduce(_ && _),
      "left_anti"
    )
  }
}

/** The history of the fleet: `silver.dim_wagon`.
  *
  * Worked out again from all recorded changes of the wagons that got new ones. So several changes in one
  * batch, changes that arrive late and repeated runs all lead to the same history.
  */
object FleetScd2 extends SparkJob {

  override val name = "fleet-scd2"

  override def run(context: JobContext): JobResult = {
    val changes = Tables.FleetChanges.read(context.spark)
    // The same rows that fleet-extract has looked at, also when a run before this one has failed in between
    val fresh = FleetDatabase.names
      .map { table =>
        val written = FleetWatermark.readFrom(context, table).fold(lit(true))(col("updated_at") > lit(_))
        col("source_table") === table && written
      }
      .reduce(_ || _)
    rebuild(changes, changes.where(fresh).select("wagon_no").distinct())
  }

  /** Works out the history of some wagons again.
    *
    * @param changes
    *   all recorded changes, also those of other wagons
    */
  def rebuild(changes: DataFrame, wagons: DataFrame): JobResult = {
    val affected = wagons.persist()
    val versions = history(changes.join(affected, Seq("wagon_no"), "left_semi")).persist()
    Tables.WagonDim.synchronize(versions, Seq("wagon_no", "valid_from"), affected)
    val result = JobResult(rowsIn = affected.count(), rowsOut = versions.count())
    affected.unpersist()
    versions.unpersist()
    result
  }

  private val Attributes = Seq("type_code", "payload_t", "keeper_code", "maintenance_status")

  /** From single statements to periods without gaps. A wagon has one row per state that it was in. */
  private[jobs] def history(changes: DataFrame): DataFrame = {
    // A correction replaces what the same table said about the same moment
    val sameMoment = Window
      .partitionBy("wagon_no", "source_table", "effective_at", "operation")
      .orderBy(col("updated_at").desc, col("_ingested_at").desc)
    val moments = changes
      .withColumn("correction", row_number().over(sameMoment))
      .where(col("correction") === 1)
      .groupBy("wagon_no", "effective_at")
      .agg(
        max(when(col("operation") === "DELETE", true).when(col("operation") === "RESTORE", false)).as("gone"),
        Attributes.map(name => max(name).as(name)): _*
      )

    // Each table tells only its own part, so the rest is carried over from before. For the time before the first
    // statement, that first statement is the best we have: rows of `wagon` are overwritten, so older ones are lost.
    val soFar = Window.partitionBy("wagon_no").orderBy("effective_at")
    val fromHere = soFar.rowsBetween(Window.currentRow, Window.unboundedFollowing)
    def carried(name: String): Column = last(name, ignoreNulls = true).over(soFar)
    val known =
      Attributes.map(name => coalesce(carried(name), first(name, ignoreNulls = true).over(fromHere)).as(name))
    val states = moments
      .select(Seq(col("wagon_no"), col("effective_at"), col("gone")) ++ known: _*)
      .withColumn("is_deleted", coalesce(carried("gone"), lit(false)))
      .withColumn(
        "hash_diff",
        sha2(
          concat_ws(
            "|",
            (Attributes :+ "is_deleted").map(name => coalesce(col(name).cast("string"), lit("∅"))): _*
          ),
          256
        )
      )

    states
      .withColumn("before", lag("hash_diff", 1).over(soFar))
      .where(col("before").isNull || col("before") =!= col("hash_diff"))
      .withColumnRenamed("effective_at", "valid_from")
      .withColumn(
        "valid_to",
        lead("valid_from", 1).over(Window.partitionBy("wagon_no").orderBy("valid_from"))
      )
      .withColumn("is_current", col("valid_to").isNull)
  }
}

/** Finds wagons that have disappeared from the database, or come back. No timestamp tells us, so all wagon
  * numbers have to be compared.
  */
object FleetReconcile extends SparkJob {

  override val name = "fleet-reconcile"

  /** If more than this share is gone, it is not the wagons that are missing. */
  private val PlausibleLoss = 0.2

  override def run(context: JobContext): JobResult = {
    val spark = context.spark
    import spark.implicits._
    val there = FleetDatabase.wagonNumbers(context).persist()
    val current = Tables.WagonDim.read(spark).where("is_current")
    val known = current.where("NOT is_deleted").select("wagon_no").persist()
    val gone = known.join(there, Seq("wagon_no"), "left_anti").withColumn("operation", lit("DELETE"))
    val back = current
      .where("is_deleted")
      .select("wagon_no")
      .join(there, "wagon_no")
      .withColumn("operation", lit("RESTORE"))

    val lost = gone.count()
    if (lost > known.count() * PlausibleLoss) {
      throw new IllegalStateException(
        s"$lost of ${known.count()} wagons are missing: this looks like a broken source"
      )
    }
    val found = gone.unionByName(back).as[(String, String)].collect().toSeq
    if (found.isEmpty) throw new NoNewData("the fleet is complete")
    log.info(s"$lost wagons have disappeared, ${found.size - lost} are back")
    val at = context.args.asOf
    val changes = found.map { case (wagon, operation) =>
      FleetChangeRow(
        FleetDatabase.Wagon,
        wagon,
        operation,
        at,
        None,
        None,
        None,
        None,
        updated_at = at,
        _ingested_at = at
      )
    }
    FleetChanges.record(changes.toDF())
    val rebuilt = FleetScd2.rebuild(Tables.FleetChanges.read(spark), changes.map(_.wagon_no).toDF("wagon_no"))
    JobResult(rowsIn = there.count(), rowsOut = rebuilt.rowsIn)
  }
}
