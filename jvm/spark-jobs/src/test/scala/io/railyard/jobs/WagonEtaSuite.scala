package io.railyard.jobs

import java.time.Instant

import io.railyard.jobs.SimulatedFeeds.Clean
import io.railyard.spark.JobResult

/** A forecast in the middle of the simulated weekend. */
trait WagonEtaSuite extends DelayGoldSuite {

  import spark.implicits._

  protected val Noon = "2026-03-28T10:00:00Z"
  protected val Table = """["gold.wagon_eta"]"""

  /** What the job `consignments-silver` would have loaded. */
  protected def loadConsignments(): Unit = {
    val ids = Clean
      .reference("location_xref")
      .filter(_("code_system") == "TAF")
      .map(row => row("code") -> row("location_id").toInt)
      .toMap
    val rows = Clean.rows.filter(_.table == "consignment").map { change =>
      val note = change.values
      ConsignmentRow(
        note.get("consignment_no"),
        note.get("wagon_no"),
        ids.get(note.get("origin_code")),
        ids.get(note.get("destination_code")),
        Instant.parse(note.get("released_at")),
        Instant.parse(note.get("released_at"))
      )
    }
    Tables.Consignment.upsert(rows.toDF(), Seq("consignment_no"))
  }

  protected def forecast(at: String, knownAt: Instant): JobResult =
    runWith(WagonEta, s"""{"at": "$at", "known_at": "$knownAt"}""")

  protected def publish(): Unit = {
    runWith(DqAudit, s"""{"datasets": $Table}""").checks.filterNot(_.passed) shouldBe empty
    runWith(Publish, s"""{"tables": $Table}""")
    ()
  }
}
