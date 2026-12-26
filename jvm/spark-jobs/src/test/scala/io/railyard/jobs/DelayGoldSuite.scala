package io.railyard.jobs

import java.nio.charset.StandardCharsets

/** Punctuality and the causes of delay, compared with what the simulator knows. */
trait DelayGoldSuite extends JobSuite {

  import spark.implicits._

  protected val dates = Seq("2026-03-27", "2026-03-28", "2026-03-29")
  protected val affected = dates.map(date => s""""$date"""").mkString("""{"affected_dates": [""", ", ", "]}")
  protected val tables =
    """["gold.train_punctuality", "gold.train_otp_daily", "gold.delay_cause", "gold.delay_attribution_daily"]"""

  /** Silver as the DAGs would have filled it. The messages skip Kafka, which has its own test. */
  protected def loadSilver(feeds: SimulatedFeeds): Unit = {
    Seq("timetables", "delay_reports", "wagon_events").foreach(domain =>
      ingest(feeds, domain, feeds.of(domain))
    )
    val rows = feeds.messages.zipWithIndex.flatMap { case (message, offset) =>
      val version = message.schemaVersion.toString
      TrainRunningMessage.parse(version, message.value) match {
        case Right(p) =>
          Some(
            TrainRunningRow(
              "t",
              0,
              offset.toLong,
              asOf,
              version,
              p.messageId,
              p.train.toString,
              p.train.originDepartureDate,
              p.location.toString,
              p.eventType,
              p.actual,
              p.reportedAt
            )
          )
        case Left(problem) if feeds eq SimulatedFeeds.Clean =>
          fail(problem + new String(message.value, StandardCharsets.UTF_8))
        case Left(_) => None // spoiled on purpose
      }
    }
    Tables.TrainRunning.insertNew(rows.toDF(), Tables.MessageKey)
    runWith(TrainRunningSilver, affected)
    ()
  }

  protected def buildAndPublish(): Unit = {
    runWith(OtpGold, affected)
    runWith(DelayCauseGold, affected)
    val audit = runWith(DqAudit, s"""{"datasets": $tables}""")
    withClue(audit.checks.filterNot(_.passed))(audit.blockingFailures shouldBe empty)
    runWith(Publish, s"""{"tables": $tables}""").rowsOut shouldBe 4
    ()
  }
}
