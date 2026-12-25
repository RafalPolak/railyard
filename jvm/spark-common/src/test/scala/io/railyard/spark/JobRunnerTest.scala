package io.railyard.spark

import java.io.{ByteArrayOutputStream, PrintStream}
import java.time.{Instant, LocalDate}

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.scalatest.EitherValues

class JobRunnerTest extends LakeSuite with EitherValues {

  private def job(work: JobContext => JobResult): SparkJob = new SparkJob {
    override val name: String = "count-wagons"
    override def run(context: JobContext): JobResult = work(context)
  }

  private val args =
    Seq("count-wagons", "--run-id", "dag/run/task/1", "--as-of", "2026-03-30T06:00:00Z", "--params", "{}")

  private def run(arguments: Seq[String])(work: JobContext => JobResult): (Int, Option[JsonNode]) = {
    val out = new ByteArrayOutputStream()
    val runner = new JobRunner(Seq(job(work)), (_, parsed) => context().copy(args = parsed))
    val code = runner.run(arguments, Map.empty, new PrintStream(out))
    (code, out.toString.linesIterator.toSeq.lastOption.map(new ObjectMapper().readTree(_)))
  }

  test("a finished job prints its result and exits with 0") {
    val (code, result) = run(args) { context =>
      context.args.asOf shouldBe Instant.parse("2026-03-30T06:00:00Z")
      JobResult(10, 8, 2, Seq("2026-03-28", "2026-03-27", "2026-03-28").map(LocalDate.parse(_)))
    }
    code shouldBe 0
    val json = result.get
    json.get("status").asText shouldBe "OK"
    json.get("job").asText shouldBe "count-wagons"
    json.get("rows_out").asLong shouldBe 8
    json.get("affected_dates").toString shouldBe """["2026-03-27","2026-03-28"]"""
    json.has("dq") shouldBe false
    json.get("duration_ms").asLong should be >= 0L
  }

  test("a blocking data quality failure exits with 20 and says why") {
    def result(severity: Severity, passed: Boolean) =
      CheckResult("silver.t", "c", severity, passed, "1 of 2 rows", "0 rows")
    val checks =
      Seq(result(Severity.Blocking, false), result(Severity.Warn, false), result(Severity.Blocking, true))
    val (code, json) = run(args)(_ => JobResult(2, 2, checks = checks))
    code shouldBe 20
    json.get.get("status").asText shouldBe "DQ_FAILED"
    json.get.at("/dq/blocking_failures").asInt shouldBe 1
    json.get.at("/dq/warnings").asInt shouldBe 1
    json.get.at("/dq/results/0/observed").asText shouldBe "1 of 2 rows"
    run(args)(_ => JobResult(2, 2, checks = checks.drop(1)))._1 shouldBe 0
  }

  test("no new data exits with 10, trouble with 1, both without a result") {
    run(args)(_ => throw new NoNewData("nothing")) shouldBe ((10, None))
    run(args)(_ => throw new IllegalStateException("boom")) shouldBe ((1, None))
  }

  test("a job that does not exist is an error") {
    run("count-trains" +: args.tail)(_ => JobResult(0, 0)) shouldBe ((1, None))
    run(Nil)(_ => JobResult(0, 0)) shouldBe ((1, None))
  }

  test("arguments are checked all at once") {
    JobArgs.parse(Seq("j", "--run-id", "x", "--speed", "9", "--params")).left.value shouldBe
      "--as-of is missing, --params is missing, --speed is unknown, --params has no value"
    JobArgs.parse(Seq("--run-id")).left.value should include("name of a job")
    JobArgs.parse(args.updated(4, "yesterday")).left.value should include("yesterday")
    JobArgs.parse(args.updated(6, "{")).isLeft shouldBe true
  }

  test("a job names the parameter it misses") {
    val parsed = JobArgs.parse(args.updated(6, """{"work": "s3://x"}""")).value
    parsed.required("work") shouldBe "s3://x"
    the[IllegalArgumentException] thrownBy parsed.required(
      "dataset"
    ) should have message "parameter dataset is missing"
  }

  test("without its settings the lake context does not even start") {
    val parsed = JobArgs.parse(args).value
    the[IllegalArgumentException] thrownBy JobRunner.lakeContext(Map.empty, parsed) should have message
      "missing environment variables: LAKE_CATALOG_URI, LAKE_CATALOG_USER, LAKE_CATALOG_PASSWORD, LAKE_WAREHOUSE"
    val env = Map(
      "LAKE_CATALOG_URI" -> "jdbc:postgresql://db/x",
      "LAKE_CATALOG_USER" -> "iceberg",
      "LAKE_CATALOG_PASSWORD" -> "secret",
      "LAKE_WAREHOUSE" -> "s3://lake/warehouse"
    )
    // The session of this test run is reused, so nothing connects anywhere
    spark.version should startWith("4.1")
    JobRunner.lakeContext(env, parsed).args shouldBe parsed
  }
}
