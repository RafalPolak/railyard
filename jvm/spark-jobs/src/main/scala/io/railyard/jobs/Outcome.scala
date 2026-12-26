package io.railyard.jobs

import java.time.Instant

import org.apache.spark.sql.{DataFrame, Dataset, Encoder}
import org.apache.spark.sql.functions.{col, lit}

/** Either a row or the reason why there is none. (Spark has no encoder for Either.) */
final case class Outcome[T](row: Option[T], reject: Option[RejectRow])

object Outcome {

  def accept[T](row: T): Outcome[T] = Outcome(Some(row), None)

  def reject[T](from: Origin, stage: String, reason: String, detail: String, raw: String): Outcome[T] =
    Outcome(
      None,
      Some(RejectRow(from.source, from.sha256, from.offset, from.ingestedAt, stage, reason, detail, raw))
    )

  /** Writes the rejects and returns the good rows, computing the outcomes only once.
    *
    * @param write
    *   what to do with the good rows
    * @return
    *   the number of good rows and of rejects
    */
  def settle[T](outcomes: Dataset[Outcome[T]], tables: Tables.BronzeTables)(
      write: Dataset[T] => Unit
  )(implicit rows: Encoder[T], rejects: Encoder[RejectRow]): (Long, Long) = {
    val once = outcomes.persist()
    try {
      val bad = once.flatMap(_.reject.toList)
      val good = once.flatMap(_.row.toList)
      val rejected = bad.count()
      if (rejected > 0) tables.rejects.insertNew(bad.toDF(), Tables.RejectKey)
      write(good)
      (good.count(), rejected)
    } finally {
      once.unpersist()
      ()
    }
  }
}

object Rejects {

  /** Replaces what a silver job has refused among some records, when it judges them again (ry16).
    *
    * @param judged
    *   all of these records, also the good ones
    */
  def replace(
      rejects: Dataset[RejectRow],
      judged: DataFrame,
      stage: String,
      tables: Tables.BronzeTables
  ): Unit =
    tables.rejects.synchronize(
      rejects.toDF(),
      Tables.RejectKey,
      judged.select(Tables.RecordKey.map(col): _*).withColumn("stage", lit(stage))
    )
}

/** The way back to the exact place in the exact file. */
final case class Origin(source: String, sha256: String, offset: Long, ingestedAt: Instant)

object RunFiles {

  /** The bronze rows that came from the files of this run. */
  def of(rows: DataFrame, shas: Seq[String]): DataFrame = {
    val spark = rows.sparkSession
    import spark.implicits._
    rows.join(shas.toDF("_file_sha256"), Seq("_file_sha256"), "left_semi")
  }
}
