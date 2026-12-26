package io.railyard.jobs

import java.io.ByteArrayInputStream
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.time.LocalDate
import java.util.HexFormat
import scala.jdk.CollectionConverters._
import scala.util.Try

import com.fasterxml.jackson.databind.ObjectMapper
import io.railyard.parsers.Format
import io.railyard.sim.feed.{Dispatch, DispatchRequest, FeedItem}
import io.railyard.sim.model.Rng

final case class Landed(name: String, sha256: String, uri: String, source: String, format: String)

/** A simulated weekend on disk, as it would stand in the landing zone, and the truth about it. */
final class SimulatedFeeds(faults: String, scenario: String = "dst_weekend") {

  private val dispatch: Dispatch =
    Dispatch.prepare(new DispatchRequest(scenario, LocalDate.of(2026, 3, 27), 3, 42, faults, null))

  private val directory: Path = Files.createTempDirectory(s"landing-$faults")

  private val sources = Map(
    "ftp_a" -> "ftp_partner_a",
    "ftp_b" -> "ftp_partner_b",
    "sftp" -> "sftp_infra_manager"
  )

  /** The files that survive validation, each content once, in the order of their arrival. */
  val files: Seq[Landed] = dispatch.items.asScala.toSeq
    .collect { case file: FeedItem.RemoteFile if sources.contains(file.target.toString) => file }
    .flatMap { file =>
      val name = file.path.substring(file.path.indexOf('/') + 1)
      val format = name.takeWhile(_ != '_') match {
        case "WMM"       => Format.TAF_XML
        case "RUCH"      => Format.PARTNER_B_CSV
        case "timetable" => Format.CIF
        case _           => Format.DELAY_CSV
      }
      val whole = Try(format.parser.parse(new ByteArrayInputStream(file.content)).forEach(_ => ())).isSuccess
      if (whole && !name.endsWith(".done")) {
        val sha256 = HexFormat.of().formatHex(Rng.sha256(file.content))
        val path = Files.write(directory.resolve(name), file.content)
        Some(Landed(name, sha256, path.toString, sources(file.target.toString), format.toString))
      } else None
    }
    .distinctBy(_.sha256)

  /** What the train describer sends, in the order in which it arrives. */
  val messages: Seq[FeedItem.Message] = dispatch.items.asScala.toSeq.collect {
    case message: FeedItem.Message => message
  }

  /** What the legacy application writes to its database. */
  val rows: Seq[FeedItem.RowChange] = dispatch.items.asScala.toSeq.collect {
    case change: FeedItem.RowChange => change
  }

  def of(domain: String): Seq[Landed] = files.filter(file => Format.of(file.format).domain == domain)

  /** A work list for a job, as ry06 to ry08 write it. */
  def workList(files: Seq[Landed]): String = {
    val mapper = new ObjectMapper()
    val root = mapper.createObjectNode()
    val entries = root.putArray("files")
    files.foreach { file =>
      entries
        .addObject()
        .put("sha256", file.sha256)
        .put("uri", file.uri)
        .put("source", file.source)
        .put("format", file.format)
        .put("schema_version", "1.0")
    }
    Files.write(Files.createTempFile(directory, "work", ".json"), mapper.writeValueAsBytes(root)).toString
  }

  /** Column name to value, for each row of a file of the ground truth. */
  def truth(name: String): Seq[Map[String, String]] = csv(dispatch.truth.get(name))

  def reference(table: String): Seq[Map[String, String]] =
    csv(dispatch.items.asScala.collectFirst {
      case file: FeedItem.RemoteFile if file.path == s"ref/$table.csv" => file.content
    }.get)

  private def csv(content: Array[Byte]): Seq[Map[String, String]] = {
    val lines = new String(content, StandardCharsets.UTF_8).linesIterator.toSeq
    val header = lines.head.split(",", -1).toSeq
    lines.tail.map(line => header.zip(line.split(",", -1).toSeq).toMap)
  }
}

object SimulatedFeeds {
  lazy val Clean = new SimulatedFeeds("none")
  lazy val Harsh = new SimulatedFeeds("harsh")
}
