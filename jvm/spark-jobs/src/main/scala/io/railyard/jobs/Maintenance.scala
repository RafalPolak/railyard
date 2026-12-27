package io.railyard.jobs

import java.time.{Duration, Instant}

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.JsonNodeFactory
import io.railyard.spark.{JobContext, JobResult, LakeConfig, Lineage, NoNewData, SparkJob}
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.functions._

/** Keeps one table of the lake small and fast (ry17).
  *
  * Parameters: `table`, and what to do with it, in this order if it is there:
  *
  *   - `delete_rows`: `{"column": ..., "older_than_days": ...}`
  *   - `compact`: many small files become few large ones. `manifests`: the same for the lists of files
  *   - `keep_days`, `keep_snapshots`: older snapshots expire, and with them the way back to them (ry14, ry16)
  *   - `orphans_after_days`: files that belong to no snapshot, left behind by jobs that were killed
  */
object MaintainTable extends SparkJob {

  override val name = "maintain-table"

  /** A draft can only be published if nobody has touched its table since. This young, it probably still will
    * be.
    */
  private val DraftInWork = Duration.ofHours(3)

  override def run(context: JobContext): JobResult = {
    val (spark, params, now) = (context.spark, context.args.params, context.args.asOf)
    val table = context.args.required("table")
    if (!table.matches("[a-z]+\\.[a-z_]+"))
      throw new IllegalArgumentException(s"$table is not the name of a table")
    val qualified = s"${LakeConfig.Catalog}.$table"
    if (draftInWork(spark, qualified, now)) throw new NoNewData(s"$table has an open draft, tomorrow then")
    Lineage.writes(LakeConfig.Catalog, table)

    val done = JsonNodeFactory.instance.objectNode()
    def before(days: String) =
      s"TIMESTAMP '${sqlTime(now.minus(Duration.ofDays(params.required(days).asLong)))}'"
    def call(procedure: String, arguments: String*): Row =
      spark
        .sql(
          s"CALL ${LakeConfig.Catalog}.system.$procedure(${(s"table => '$qualified'" +: arguments).mkString(", ")})"
        )
        .head()

    Option(params.get("delete_rows")).foreach { rows =>
      val limit = now.minus(Duration.ofDays(rows.required("older_than_days").asLong))
      val column = rows.required("column").asText
      val old = s"$column < TIMESTAMP '${sqlTime(limit)}'"
      done.put("rows_deleted", spark.table(qualified).where(old).count())
      spark.sql(s"DELETE FROM $qualified WHERE $old")
    }
    if (params.path("compact").asBoolean) {
      val result = call("rewrite_data_files", "options => map('min-input-files', '5')")
      done.put("files_before", result.getInt(0)).put("files_after", result.getInt(1))
    }
    if (params.path("manifests").asBoolean)
      done.put("manifests_rewritten", call("rewrite_manifests").getInt(0))
    if (params.has("keep_days")) {
      val result = call(
        "expire_snapshots",
        s"older_than => ${before("keep_days")}",
        s"retain_last => ${params.required("keep_snapshots").asInt}"
      )
      done.put("data_files_deleted", result.getLong(0))
    }
    if (params.has("orphans_after_days")) {
      // Our S3 client can list a prefix itself. Without that, Spark would need Hadoop's S3 support.
      val orphans = spark.sql(
        s"CALL ${LakeConfig.Catalog}.system.remove_orphan_files(table => '$qualified', " +
          s"older_than => ${before("orphans_after_days")}, prefix_listing => true)"
      )
      done.put("orphans_deleted", orphans.count())
    }
    val snapshots = spark.table(s"$qualified.snapshots").count()
    val files =
      spark.table(s"$qualified.files").agg(count(lit(1)), coalesce(sum("file_size_in_bytes"), lit(0L))).head()
    done.put("snapshots", snapshots).put("files", files.getLong(0)).put("bytes", files.getLong(1))
    log.info(s"$table: $done")
    JobResult(
      rowsIn = files.getLong(0),
      rowsOut = files.getLong(0),
      details = Map[String, JsonNode](table -> done)
    )
  }

  private def draftInWork(spark: SparkSession, qualified: String, now: Instant): Boolean = !spark
    .table(s"$qualified.refs")
    .where(col("type") === "BRANCH" && col("name").startsWith("audit_"))
    .join(spark.table(s"$qualified.snapshots"), "snapshot_id")
    .where(col("committed_at") > now.minus(DraftInWork))
    .isEmpty

  private def sqlTime(time: Instant): String = time.toString.replace('T', ' ').stripSuffix("Z")
}
