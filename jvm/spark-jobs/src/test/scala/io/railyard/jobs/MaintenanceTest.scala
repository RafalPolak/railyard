package io.railyard.jobs

import java.time.{Duration, Instant}

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import io.railyard.spark.NoNewData

class MaintenanceTest extends JobSuite {

  import spark.implicits._

  private val Table = "silver.weather_hourly"

  /** As if it ran some days from now. */
  private def maintain(params: String, inDays: Long = 0): JsonNode = {
    val some = context()
    val args = some.args.copy(
      asOf = Instant.now().plus(Duration.ofDays(inDays)),
      params = new ObjectMapper().readTree(s"""{"table": "$Table", $params}""")
    )
    attempt(MaintainTable, some.copy(args = args)).details(Table)
  }

  private def hour(n: Int, old: Boolean = false): WeatherRow =
    WeatherRow(
      1,
      (if (old) Instant.now().minus(Duration.ofDays(40)) else Instant.parse("2027-01-01T00:00:00Z"))
        .plusSeconds(n * 60L),
      Some(n),
      None,
      None,
      None
    )

  private def write(times: Int): Unit =
    (1 to times).foreach(n => Tables.Weather.insertNew(Seq(hour(n)).toDF(), Seq("hour_utc")))

  test("many small files become one, old snapshots go, and the rows stay") {
    write(6)
    val rows = content(Table)
    val compact = maintain(""""compact": true, "manifests": true""")
    (compact.get("files_before").asInt, compact.get("files_after").asInt) shouldBe ((6, 1))
    content(Table) shouldBe rows
    compact.get("snapshots").asInt should be > 6

    maintain(""""keep_days": 7, "keep_snapshots": 2""")
      .get("snapshots")
      .asInt should be > 6 // nothing is old yet
    val later = maintain(""""keep_days": 7, "keep_snapshots": 2""", inDays = 8)
    later.get("snapshots").asInt shouldBe 2
    later.get("data_files_deleted").asLong shouldBe 6
    content(Table) shouldBe rows
  }

  test("rows that are too old are deleted") {
    Tables.Weather.insertNew(Seq(hour(1, old = true), hour(2)).toDF(), Seq("hour_utc"))
    val params = """"delete_rows": {"column": "hour_utc", "older_than_days": 30}"""
    maintain(params).get("rows_deleted").asLong shouldBe 1
    table(Table).count() shouldBe 1
    maintain(params).get("rows_deleted").asLong shouldBe 0
  }

  test("what no snapshot knows is removed, but only when it is old") {
    write(1)
    val folder = table(s"$Table.files").select("file_path").as[String].head().replaceAll("[^/]*$", "")
    val orphan = java.nio.file.Files
      .writeString(java.nio.file.Path.of(folder.stripPrefix("file:"), "orphan.parquet"), "x")
    maintain(""""orphans_after_days": 3""").get("orphans_deleted").asInt shouldBe 0
    val longAgo = java.nio.file.attribute.FileTime.from(Instant.now().minus(Duration.ofDays(4)))
    java.nio.file.Files.setLastModifiedTime(orphan, longAgo)
    maintain(""""orphans_after_days": 3""").get("orphans_deleted").asInt shouldBe 1
    java.nio.file.Files.exists(orphan) shouldBe false
    table(Table).count() shouldBe 1
  }

  test("a table with an open draft is left alone, unless the draft was forgotten") {
    write(1)
    Tables.Weather.draft("audit_x", Seq(hour(2)).toDF(), $"hour_utc" > "2026-01-01")
    an[NoNewData] should be thrownBy maintain(""""compact": true""")
    maintain(""""compact": true""", inDays = 1).has("files_before") shouldBe true
  }

  test("only names of tables") {
    an[IllegalArgumentException] should be thrownBy
      run(MaintainTable, "table" -> "silver.x'); DROP TABLE y")
  }
}
