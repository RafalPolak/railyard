package io.railyard.spark

import java.nio.file.Files
import java.sql.DriverManager
import java.time.Instant

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.types.StructType

class LakeTableTest extends LakeSuite {

  import spark.implicits._

  private val events = LakeTable(
    "silver.events",
    StructType.fromDDL("wagon STRING, at TIMESTAMP, note STRING"),
    partitioning = Some("days(at)")
  )

  private def rows(values: (String, String, String)*): DataFrame =
    values.map { case (wagon, at, note) => (wagon, Instant.parse(at), note) }.toDF("wagon", "at", "note")

  private val friday = "2026-03-27T10:00:00Z"
  private val saturday = "2026-03-28T10:00:00Z"

  test("inserting the same rows again changes nothing") {
    val batch = rows(("A", friday, "x"), ("B", friday, null), ("A", friday, "copy in the same batch"))
    events.insertNew(batch, Seq("wagon", "at"))
    val once = content("silver.events")
    events.insertNew(batch, Seq("wagon", "at"))
    content("silver.events") shouldBe once
    once should have size 2
  }

  test("columns are matched by name and extra ones are ignored") {
    events.insertNew(rows(("A", friday, "x")).selectExpr("note", "at", "wagon", "1 AS extra"), Seq("wagon"))
    table("silver.events").columns shouldBe Array("wagon", "at", "note")
    table("silver.events").head().getString(0) shouldBe "A"
  }

  test("replacing a day leaves the other days alone, even when nothing remains") {
    events.insertNew(rows(("A", friday, "old"), ("B", saturday, "keep")), Seq("wagon"))
    val onFriday = $"at" >= "2026-03-27" && $"at" < "2026-03-28"
    events.replaceWhere(rows(("C", friday, "new")), onFriday)
    table("silver.events").select("wagon").as[String].collect().toSet shouldBe Set("B", "C")
    events.replaceWhere(rows(), onFriday)
    table("silver.events").select("wagon").as[String].collect().toSet shouldBe Set("B")
  }

  test("synchronizing inserts, updates and deletes, but only within its scope") {
    val key = Seq("wagon", "at")
    val scope = Seq("A", "C").toDF("wagon")
    events.insertNew(rows(("A", friday, "old"), ("A", saturday, "obsolete"), ("B", friday, "elsewhere")), key)
    val wanted = rows(("A", friday, "new"), ("C", friday, null))
    events.synchronize(wanted, key, scope)
    val expected = Set(("A", friday, "new"), ("B", friday, "elsewhere"), ("C", friday, null))
    def found = table("silver.events")
      .as[(String, Instant, String)]
      .collect()
      .map(row => (row._1, row._2.toString, row._3))
      .toSet
    found shouldBe expected.map(row => (row._1, Instant.parse(row._2).toString, row._3))
    events.synchronize(wanted, key, scope)
    found should have size 3
    events.synchronize(rows(), key, scope)
    found.map(_._1) shouldBe Set("B")
  }

  test("an upsert never deletes") {
    events.upsert(rows(("A", friday, "x"), ("B", friday, "x")), Seq("wagon", "at"))
    events.upsert(rows(("A", friday, "y"), ("C", friday, "y")), Seq("wagon", "at"))
    table("silver.events").select("wagon", "note").as[(String, String)].collect().toSet shouldBe
      Set("A" -> "y", "B" -> "x", "C" -> "y")
  }

  // --- Write-Audit-Publish --------------------------------------------------------------------

  private val onFriday = $"at" >= "2026-03-27" && $"at" < "2026-03-28"

  private def wagons(rows: DataFrame): Set[String] = rows.select("wagon").as[String].collect().toSet

  test("a draft is invisible until it is published") {
    events.insertNew(rows(("A", friday, "old"), ("B", saturday, "keep")), Seq("wagon"))
    events.draft("audit_1", rows(("C", friday, "new")), onFriday)
    wagons(table("silver.events")) shouldBe Set("A", "B")
    wagons(events.readDraft(spark, "audit_1")) shouldBe Set("B", "C")
    events.publish(spark, "audit_1") shouldBe true
    wagons(table("silver.events")) shouldBe Set("B", "C")
    // A retry of a publication that has worked
    events.publish(spark, "audit_1") shouldBe false
    wagons(table("silver.events")) shouldBe Set("B", "C")
  }

  test("a retry starts its draft again, and drafts of other runs do not disturb") {
    events.draft("audit_1", rows(("half", friday, "x")), onFriday)
    events.draft("audit_2", rows(("other", friday, "x")), onFriday)
    events.draft("audit_1", rows(("whole", friday, "x")), onFriday)
    wagons(events.readDraft(spark, "audit_1")) shouldBe Set("whole")
    table("silver.events").count() shouldBe 0
    events.publish(spark, "audit_1") shouldBe true
    wagons(table("silver.events")) shouldBe Set("whole")
  }

  // --- Earlier states -------------------------------------------------------------------------

  test("the table as it was at a moment, also if that state was rolled back later") {
    events.snapshotAt(spark, Instant.now()) shouldBe None
    events.readSnapshot(spark, None).count() shouldBe 0
    events.insertNew(rows(("A", friday, "x")), Seq("wagon"))
    val (first, then) = (events.current(spark).get, Instant.now())
    events.insertNew(rows(("B", friday, "x")), Seq("wagon"))
    val (second, later) = (events.current(spark).get, Instant.now())

    events.snapshotAt(spark, then) shouldBe Some(first)
    wagons(events.readSnapshot(spark, events.snapshotAt(spark, then))) shouldBe Set("A")
    events.rollbackTo(spark, first)
    wagons(table("silver.events")) shouldBe Set("A")
    events.current(spark) shouldBe Some(first)
    events.snapshotAt(spark, later) shouldBe Some(second)
    events.hasSnapshot(spark, second) shouldBe true
    events.hasSnapshot(spark, 42) shouldBe false
  }

  test("a session on a branch reads and writes there, whatever the method") {
    events.insertNew(rows(("A", friday, "x"), ("B", friday, "x")), Seq("wagon"))
    events.openBranch(spark, "audit_1")
    spark.conf.set("spark.wap.branch", "audit_1")
    try {
      events.insertNew(rows(("C", saturday, "x")), Seq("wagon"))
      events.deleteAll(spark, "wagon", Seq("A", "it's"))
      events.deleteAll(spark, "wagon", Seq("B"), also = "note = 'y'")
      events.deleteAll(spark, "wagon", Nil)
      events.replaceWhere(rows(("D", saturday, "x")), $"at" >= "2026-03-28")
      wagons(events.read(spark)) shouldBe Set("B", "D")
    } finally spark.conf.unset("spark.wap.branch")
    wagons(events.read(spark)) shouldBe Set("A", "B")
    events.hasBranch(spark, "audit_1") shouldBe true
    events.publish(spark, "audit_1") shouldBe true
    wagons(events.read(spark)) shouldBe Set("B", "D")

    events.openBranch(spark, "audit_2")
    events.dropBranch(spark, "audit_2")
    events.dropBranch(spark, "audit_2") // a retry
    events.hasBranch(spark, "audit_2") shouldBe false
  }

  test("reading a table that nobody has written to gives no rows") {
    events.read(spark).count() shouldBe 0
  }

  // --- Landing --------------------------------------------------------------------------------

  private val directory = Files.createTempDirectory("landing")
  private val landing = context().landing

  test("the work list leaves out what validation has refused") {
    val list = write(
      directory,
      "work.json",
      """{"files": [
        {"sha256": "aa", "uri": "s3://l/a", "source": "ftp_partner_a", "format": "taf_xml", "schema_version": "1.0"},
        {"sha256": "bb", "uri": "s3://l/b", "source": "ftp_partner_a", "format": "taf_xml", "schema_version": "1.0",
         "reason": "TRUNCATED"}]}"""
    )
    landing.workList(list) shouldBe Seq(LandedFile("aa", "s3://l/a", "ftp_partner_a", "taf_xml", "1.0"))
  }

  test("an empty work list means there is nothing to do") {
    val list = write(directory, "empty.json", """{"files": []}""")
    an[NoNewData] should be thrownBy landing.workList(list)
  }

  test("a file is written as a whole, and again if need be") {
    val landing = context().landing
    val uri = Files.createTempDirectory("out").resolve("deeper/a.csv").toString
    Seq("first", "second").foreach(text => landing.write(uri, text.getBytes("UTF-8")))
    val stream = landing.open(uri)
    try new String(stream.readAllBytes(), "UTF-8") shouldBe "second"
    finally stream.close()
  }

  test("in production files come from S3") {
    val lake = LakeConfig("jdbc:x", "u", "p", "s3://lake", Some("http://seaweedfs:8333"))
    Landing.s3(lake) should not be null
  }

  // --- Reference ------------------------------------------------------------------------------

  test("the crosswalk comes from the warehouse, without retired codes") {
    val url = "jdbc:h2:mem:warehouse;DB_CLOSE_DELAY=-1;DATABASE_TO_UPPER=false"
    val connection = DriverManager.getConnection(url, "sa", "x")
    try {
      val statement = connection.createStatement()
      statement.execute("CREATE SCHEMA ref")
      statement.execute("CREATE TABLE ref.locations (location_id INT, timezone VARCHAR(40), active BOOLEAN)")
      statement.execute(
        "CREATE TABLE ref.location_xref (code_system VARCHAR(20), code VARCHAR(20), location_id INT, active BOOLEAN)"
      )
      val env = Map("WAREHOUSE_JDBC_URL" -> url, "WAREHOUSE_USER" -> "sa", "WAREHOUSE_PASSWORD" -> "x")
      val warehouse = Reference.warehouse(env)
      (the[IllegalStateException] thrownBy warehouse.crosswalk(spark)).getMessage should include("run ry02")

      statement.execute(
        "INSERT INTO ref.locations VALUES (1, 'Europe/Warsaw', true), (2, 'Europe/Vilnius', false)"
      )
      statement.execute(
        "INSERT INTO ref.location_xref VALUES " +
          "('TAF', 'XA10010', 1, true), ('TIPLOC', 'OLD', 1, false), ('TAF', 'XB20010', 2, true)"
      )
      val crosswalk = warehouse.crosswalk(spark)
      crosswalk shouldBe Map(("TAF", "XA10010") -> Place(1, "Europe/Warsaw"))
      crosswalk.values.head.zoneId.getId shouldBe "Europe/Warsaw"
    } finally connection.close()
  }
}
