package io.railyard.jobs

import java.nio.file.{Files, Path}
import java.time.Instant

import org.apache.spark.sql.DataFrame

class OutboundExtractTest extends JobSuite {

  import spark.implicits._

  private def at(clock: String): Instant = Instant.parse(s"2026-03-27T$clock:00Z")

  private def event(wagon: String, kind: String, clock: String, place: Int = 1): WagonEventRow =
    WagonEventRow(wagon, kind, place, at(clock), None, None, at(clock), "ftp_partner_a", 1)

  private def kept(wagon: String, by: String, from: String, to: Option[String] = None): WagonDimRow =
    WagonDimRow(wagon, at(from), to.map(at), to.isEmpty, false, None, None, Some(by), None, "h")

  private def extract(partner: String): Map[String, String] = {
    val target = Files.createTempDirectory("outbound")
    val result = runWith(
      OutboundExtract,
      s"""{"partner": "$partner", "from": "${at("06:00")}", "to": "${at("18:00")}", "target": "$target"}"""
    )
    val files = result.details("files")
    (0 until files.size).map { n =>
      val name = files.get(n).get("name").asText
      name -> Files.readString(Path.of(target.toString, name))
    }.toMap
  }

  private def write(rows: DataFrame, table: io.railyard.spark.LakeTable, key: String*): Unit =
    table.insertNew(rows, key)

  test("a partner reads about its own wagons, as long as they were its own") {
    write(
      Seq(kept("1", "RA", "00:00", Some("12:00")), kept("1", "RB", "12:00"), kept("2", "RB", "00:00")).toDF(),
      Tables.WagonDim,
      "wagon_no",
      "valid_from"
    )
    write(
      Seq(
        event("1", "ARRIVED", "05:00"),
        event("1", "INSPECTED", "07:00"),
        event("1", "DEPARTED", "13:00"),
        event("2", "ARRIVED", "08:00"),
        event("2", "DEPARTED", "19:00")
      ).toDF(),
      Tables.WagonEvent,
      "wagon_no",
      "event_ts"
    )
    def eta(wagon: String, clock: String) = WagonEtaRow(
      at(clock),
      wagon,
      s"CN$wagon",
      4,
      1,
      "ARRIVED",
      None,
      None,
      None,
      Some(0),
      Some(at("20:00")),
      None,
      None,
      "LOW",
      true,
      Some("NO_ROOM")
    )
    write(
      Seq(eta("1", "10:00"), eta("1", "16:00"), eta("2", "16:00")).toDF(),
      Tables.WagonEta,
      "as_of",
      "wagon_no"
    )

    val a = extract("RA")
    a("movements.csv") shouldBe
      "wagon_no,event_type,location_code,event_ts,train_uid,track\r\n1,INSPECTED,XA10010,2026-03-27T07:00:00Z,,\r\n"
    a("etas.csv").linesIterator.size shouldBe 1 // it was sold before the last forecast
    a("dwell.xml") should not include "<Yard "

    val b = extract("RB")
    b("movements.csv").linesIterator.map(_.take(10)).toSeq.tail shouldBe Seq("2,ARRIVED,", "1,DEPARTED")
    b("etas.csv").linesIterator.toSeq(1) shouldBe
      "1,CN1,XA10110,2026-03-27T16:00:00Z,2026-03-27T20:00:00Z,,LOW,NO_ROOM"
    b("dwell.xml") should include("""<Yard code="XA10010" wagons="1" medianHours="8.0" p90Hours="8.0"/>""")
    extract("RB") shouldBe b
  }

  test("a partner without wagons gets empty files, not none") {
    extract("RC").keySet shouldBe Set("movements.csv", "etas.csv", "dwell.xml")
  }
}
