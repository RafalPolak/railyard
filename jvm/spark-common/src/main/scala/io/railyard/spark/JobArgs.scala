package io.railyard.spark

import java.time.{Instant, LocalDate}
import scala.jdk.CollectionConverters._
import scala.util.Try

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}

/** What Airflow tells a job (ADR-0007).
  *
  * @param asOf
  *   the time the run stands for. Jobs use it instead of the clock, so that a rerun writes the same rows
  */
final case class JobArgs(job: String, runId: String, asOf: Instant, params: JsonNode) {

  /** A parameter the job cannot do without. */
  def required(name: String): String =
    Option(params.get(name))
      .map(_.asText)
      .getOrElse(throw new IllegalArgumentException(s"parameter $name is missing"))

  /** The branch that the jobs of one DAG run share, whatever their task and attempt. */
  def branch: String = {
    val run = runId.split("/").take(2).mkString("/")
    val digest = java.security.MessageDigest.getInstance("SHA-256").digest(run.getBytes("UTF-8"))
    "audit_" + digest.take(6).map(byte => f"$byte%02x").mkString
  }

  /** A list of dates, as another job has reported it. Empty if there is none. */
  def dates(name: String): Seq[LocalDate] =
    params.path(name).elements().asScala.map(date => LocalDate.parse(date.asText)).toSeq
}

/** Reads the command line. */
object JobArgs {

  private val Options = List("--run-id", "--as-of", "--params")

  /** The arguments, or everything that is wrong with them. */
  def parse(args: Seq[String]): Either[String, JobArgs] =
    args.toList match {
      case job :: options if !job.startsWith("-") =>
        val values = options.grouped(2).collect { case List(name, value) => name -> value }.toMap
        val problems = Options.filterNot(values.contains).map(name => s"$name is missing") ++
          values.keySet.diff(Options.toSet).map(name => s"$name is unknown") ++
          (if (options.size % 2 == 1) List(s"${options.last} has no value") else Nil)
        for {
          _ <- Either.cond(problems.isEmpty, (), problems.mkString(", "))
          asOf <- Try(Instant.parse(values("--as-of"))).toEither.left.map(_.getMessage)
          params <- Try(new ObjectMapper().readTree(values("--params"))).toEither.left.map(_.getMessage)
        } yield JobArgs(job, values("--run-id"), asOf, params)
      case _ => Left("the first argument is the name of a job")
    }
}
