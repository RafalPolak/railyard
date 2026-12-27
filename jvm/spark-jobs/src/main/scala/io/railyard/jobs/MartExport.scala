package io.railyard.jobs

import java.sql.{Connection, DriverManager}
import java.time.LocalDate

import scala.util.Using

import io.railyard.spark.{JobContext, JobResult, LakeTable, Lineage, SparkJob}
import org.apache.spark.sql.{DataFrame, SaveMode}
import org.apache.spark.sql.functions._

/** Copies published gold tables to the schema `mart` of the warehouse, for dashboards.
  *
  * Parameters: `tables`, and `affected_dates` to replace only these days. Without dates everything is
  * replaced.
  *
  * Spark fills staging tables, which takes a while and which nobody reads. Then one transaction moves all
  * days of all tables, so a dashboard sees either the old numbers or the new ones, and never numbers that do
  * not fit together.
  */
object MartExport extends SparkJob {

  override val name = "mart-export"

  private final case class Load(table: LakeTable, staging: String, rows: Long) {
    val mart: String = s"mart.${table.name.stripPrefix("gold.")}"
    val columns: String = table.schema.fieldNames.mkString(", ")
  }

  override def run(context: JobContext): JobResult = {
    val dates = context.args.dates("affected_dates")
    val url = context.setting("WAREHOUSE_JDBC_URL")
    Using.resource(
      DriverManager
        .getConnection(url, context.setting("WAREHOUSE_USER"), context.setting("WAREHOUSE_PASSWORD"))
    ) { connection =>
      val tables = GoldTables.named(context)
      try {
        val loads = tables.map(stage(context, connection, _, dates))
        swap(connection, loads, dates)
        loads.foreach(load => log.info(s"${load.mart}: ${load.rows} rows, visible now"))
        val rows = loads.map(_.rows).sum
        JobResult(rowsIn = rows, rowsOut = rows, affectedDates = dates)
      } finally
        tables.foreach(table => execute(connection, s"DROP TABLE IF EXISTS ${stagingOf(context, table)}"))
    }
  }

  private def stage(
      context: JobContext,
      connection: Connection,
      table: LakeTable,
      dates: Seq[LocalDate]
  ): Load = {
    val rows = daysOf(table, table.read(context.spark), dates).persist()
    val load = Load(table, stagingOf(context, table), rows.count())
    execute(connection, s"DROP TABLE IF EXISTS ${load.staging}")
    execute(connection, s"CREATE TABLE ${load.staging} AS SELECT * FROM ${load.mart} WITH NO DATA")
    rows.write
      .mode(SaveMode.Append)
      .format("jdbc")
      .option("url", context.setting("WAREHOUSE_JDBC_URL"))
      .option("user", context.setting("WAREHOUSE_USER"))
      .option("password", context.setting("WAREHOUSE_PASSWORD"))
      .option("dbtable", load.staging)
      .save()
    rows.unpersist()
    load
  }

  /** The same for every attempt of a run, so that a retry cleans up after a container that was killed. */
  private def stagingOf(context: JobContext, table: LakeTable): String =
    s"mart.staging_${context.args.branch}_${table.name.stripPrefix("gold.")}"

  private def daysOf(table: LakeTable, rows: DataFrame, dates: Seq[LocalDate]): DataFrame =
    if (GoldTables.NewestOnly(table.name)) {
      val when = GoldTables.DayOf(table.name)
      rows.where(col(when) === rows.select(max(when)).head().get(0))
    } else if (dates.isEmpty) rows
    else rows.where(to_date(col(GoldTables.DayOf(table.name))).isin(dates: _*))

  private def swap(connection: Connection, loads: Seq[Load], dates: Seq[LocalDate]): Unit = {
    connection.setAutoCommit(false)
    try {
      loads.foreach { load =>
        Lineage.writes("warehouse", load.mart)
        // The session's time zone must not decide which hours belong to a day
        val day = GoldTables.DayOf(load.table.name) match {
          case hour @ "hour_utc" => s"CAST($hour AT TIME ZONE 'UTC' AS date)"
          case date              => date
        }
        val some =
          if (dates.isEmpty || GoldTables.NewestOnly(load.table.name)) ""
          else dates.map(date => s"DATE '$date'").mkString(s" WHERE $day IN (", ", ", ")")
        execute(connection, s"DELETE FROM ${load.mart}$some")
        execute(
          connection,
          s"INSERT INTO ${load.mart} (${load.columns}) SELECT ${load.columns} FROM ${load.staging}"
        )
      }
      connection.commit()
    } catch {
      case problem: Throwable =>
        connection.rollback()
        throw problem
    } finally connection.setAutoCommit(true)
  }

  private def execute(connection: Connection, sql: String): Unit = {
    Using.resource(connection.createStatement())(_.execute(sql))
    ()
  }
}
