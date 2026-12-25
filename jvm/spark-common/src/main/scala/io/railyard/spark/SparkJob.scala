package io.railyard.spark

import org.apache.spark.sql.SparkSession

/** One job. Everything that computes belongs into pure functions from DataFrame to DataFrame, so that `run`
  * only reads and writes.
  */
trait SparkJob {

  /** The first argument on the command line, for example `bronze-load`. */
  def name: String

  def run(context: JobContext): JobResult
}

/** What a job may use. Tests pass a local session, a temporary lake and a handful of locations. */
final case class JobContext(spark: SparkSession, args: JobArgs, landing: Landing, reference: Reference)
