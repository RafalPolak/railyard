package io.railyard.spark

import java.time.LocalDate

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode

/** What a job reports on its last line. Counts and names only: data stays in the lake.
  *
  * @param affectedDates
  *   event dates whose content changed. Consumers recompute these days and no others
  */
final case class JobResult(
    rowsIn: Long,
    rowsOut: Long,
    rowsRejected: Long = 0,
    affectedDates: Seq[LocalDate] = Nil,
    checks: Seq[CheckResult] = Nil
) {

  def blockingFailures: Seq[CheckResult] = checks.filter(c => !c.passed && c.severity == Severity.Blocking)

  def status: String = if (blockingFailures.isEmpty) "OK" else "DQ_FAILED"

  def exitCode: Int = if (blockingFailures.isEmpty) ExitCode.Ok else ExitCode.BlockingDataQuality

  def json(job: String, durationMs: Long): String = {
    val mapper = new ObjectMapper()
    val node: ObjectNode = mapper.createObjectNode()
    node.put("status", status).put("job", job)
    node.put("rows_in", rowsIn).put("rows_out", rowsOut).put("rows_rejected", rowsRejected)
    val dates = node.putArray("affected_dates")
    affectedDates.map(_.toString).distinct.sorted.foreach(date => dates.add(date))
    if (checks.nonEmpty) {
      val dq = node.putObject("dq")
      dq.put("blocking_failures", blockingFailures.size)
      dq.put("warnings", checks.count(c => !c.passed && c.severity == Severity.Warn))
      val results = dq.putArray("results")
      checks.foreach { check =>
        results
          .addObject()
          .put("dataset", check.dataset)
          .put("check", check.check)
          .put("severity", check.severity.name)
          .put("passed", check.passed)
          .put("observed", check.observed)
          .put("expected", check.expected)
      }
    }
    node.put("duration_ms", durationMs)
    mapper.writeValueAsString(node)
  }
}

object ExitCode {
  val Ok = 0
  val NoNewData = 10
  val BlockingDataQuality = 20
  val Unexpected = 1
}

/** Thrown by a job that finds nothing to do. Airflow shows the task as skipped. */
final class NoNewData(message: String) extends RuntimeException(message)
