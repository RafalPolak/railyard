package io.railyard.spark

import java.io.PrintStream
import scala.util.control.NonFatal

import org.apache.spark.sql.SparkSession
import org.slf4j.{LoggerFactory, MDC}

/** The frame around every job: arguments, session, result line and exit code (ADR-0007). */
final class JobRunner(jobs: Seq[SparkJob], contextFor: (Map[String, String], JobArgs) => JobContext) {

  private val log = LoggerFactory.getLogger(classOf[JobRunner])

  /** Runs the job that the first argument names.
    *
    * @param out
    *   gets the result line, and nothing else
    * @return
    *   the exit code
    */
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
        // On every line from here on. A log collector can put the lines of one run together by that.
        MDC.put("run", parsed.runId)
        MDC.put("job", parsed.job)
        try {
          log.info(s"${parsed.job} for ${parsed.runId} as of ${parsed.asOf}, with ${parsed.params}")
          execute(job, parsed, env, out, started)
        } finally MDC.clear()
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
      val duration = (System.nanoTime() - started) / 1000000
      log.info(
        s"${result.status} after $duration ms: ${result.rowsIn} rows in, ${result.rowsOut} out, " +
          s"${result.rowsRejected} rejected; read ${names(Lineage.inputs)}; wrote ${names(Lineage.outputs)}"
      )
      out.println(result.json(job.name, duration, Lineage.inputs, Lineage.outputs))
      result.exitCode
    } catch {
      case nothing: NoNewData =>
        log.info(s"nothing to do: ${nothing.getMessage}")
        ExitCode.NoNewData
      case NonFatal(problem) =>
        log.error(s"${job.name} failed", problem)
        ExitCode.Unexpected
    }

  private def names(tables: Seq[String]): String = if (tables.isEmpty) "nothing" else tables.mkString(", ")
}

/** How jobs run in production. Tests bring a context of their own. */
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
