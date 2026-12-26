package io.railyard.spark

import java.io.PrintStream
import scala.util.control.NonFatal

import org.apache.spark.sql.SparkSession
import org.slf4j.LoggerFactory

/** The frame around every job: arguments, session, result line and exit code (ADR-0007). */
final class JobRunner(jobs: Seq[SparkJob], contextFor: (Map[String, String], JobArgs) => JobContext) {

  private val log = LoggerFactory.getLogger(classOf[JobRunner])

  def run(args: Seq[String], env: Map[String, String], out: PrintStream): Int = {
    val started = System.nanoTime()
    val prepared = for {
      parsed <- JobArgs.parse(args)
      job <- jobs
        .find(_.name == parsed.job)
        .toRight(s"unknown job ${parsed.job}, choose ${jobs.map(_.name).mkString(", ")}")
    } yield (parsed, job)
    prepared match {
      case Left(problem) =>
        log.error(problem)
        ExitCode.Unexpected
      case Right((parsed, job)) =>
        log.info(s"${parsed.job} for ${parsed.runId} as of ${parsed.asOf}")
        execute(job, parsed, env, out, started)
    }
  }

  private def execute(
      job: SparkJob,
      args: JobArgs,
      env: Map[String, String],
      out: PrintStream,
      started: Long
  ): Int =
    try {
      Lineage.forget()
      val result = job.run(contextFor(env, args))
      result.checks.filterNot(_.passed).foreach(check => log.warn(s"data quality: $check"))
      val duration = (System.nanoTime() - started) / 1000000
      out.println(result.json(job.name, duration, Lineage.inputs, Lineage.outputs))
      result.exitCode
    } catch {
      case nothing: NoNewData =>
        log.info(nothing.getMessage)
        ExitCode.NoNewData
      case NonFatal(problem) =>
        log.error(s"${job.name} failed", problem)
        ExitCode.Unexpected
    }
}

object JobRunner {

  /** The context in production: a session on the lake, S3 for landed files, the warehouse for reference data.
    */
  def lakeContext(env: Map[String, String], args: JobArgs): JobContext = {
    val lake = LakeConfig.fromEnv(env).fold(problem => throw new IllegalArgumentException(problem), identity)
    val session = lake.sparkConf.foldLeft(SparkSession.builder().appName(args.job)) {
      case (builder, (key, value)) =>
        builder.config(key, value)
    }
    JobContext(session.getOrCreate(), args, Landing.s3(lake), Reference.warehouse(env), env)
  }
}
