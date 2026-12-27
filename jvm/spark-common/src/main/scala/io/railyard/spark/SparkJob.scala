package io.railyard.spark

import org.apache.spark.sql.SparkSession
import org.slf4j.{Logger, LoggerFactory}

/** One job. Everything that computes belongs into pure functions from DataFrame to DataFrame, so that `run`
  * only reads and writes.
  */
trait SparkJob {

  /** The first argument on the command line, for example `bronze-load`. */
  def name: String

  /** For what the result line does not say: decisions, and numbers from the middle of the work. What every
    * job has in common is logged by [[JobRunner]], [[LakeTable]] and [[DataQuality]].
    */
  protected lazy val log: Logger = LoggerFactory.getLogger(getClass.getName.stripSuffix("$"))

  /** Does the work. Has to be repeatable: Airflow runs it again whenever something goes wrong.
    *
    * @throws NoNewData
    *   if there is nothing to do
    */
  def run(context: JobContext): JobResult
}

/** What a job may use. Tests pass a local session, a temporary lake and a handful of locations. */
final case class JobContext(
    spark: SparkSession,
    args: JobArgs,
    landing: Landing,
    reference: Reference,
    settings: Map[String, String]
) {

  /** The address of a system, or a secret, from the environment of the container. */
  def setting(name: String): String =
    settings.getOrElse(name, throw new IllegalArgumentException(s"environment variable $name is missing"))
}
