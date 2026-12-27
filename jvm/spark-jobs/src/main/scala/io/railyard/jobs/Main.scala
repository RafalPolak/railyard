package io.railyard.jobs

import io.railyard.spark.{JobRunner, SparkJob}

/** Entry point of the job image. */
object Main {

  val jobs: Seq[SparkJob] =
    Seq(
      BronzeLoad,
      TimetableSilver,
      ScheduleEffective,
      WagonEventsSilver,
      DelayReportsSilver,
      WeatherSilver,
      FleetExtract,
      FleetScd2,
      FleetReconcile,
      TrainRunningStream,
      TrainRunningSilver,
      YardGold,
      OtpGold,
      DelayCauseGold,
      ConsignmentsSilver,
      WagonEta,
      DqAudit,
      Publish,
      MartExport,
      ReprocessPrepare,
      ReprocessReplay,
      ReprocessDay,
      ReprocessCompare,
      ReprocessFinish,
      ReprocessUndo,
      MaintainTable,
      OutboundExtract
    )

  /** The exit code says what Airflow has to do next (ADR-0007). */
  def main(args: Array[String]): Unit =
    sys.exit(new JobRunner(jobs, JobRunner.lakeContext).run(args.toSeq, sys.env, System.out))
}
