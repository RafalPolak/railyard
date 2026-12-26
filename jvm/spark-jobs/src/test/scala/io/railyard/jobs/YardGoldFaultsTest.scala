package io.railyard.jobs

import io.railyard.jobs.SimulatedFeeds.Harsh

/** On its own, because test classes run side by side and this takes a while. */
class YardGoldFaultsTest extends YardGoldSuite {

  import spark.implicits._

  test("with lost reports the numbers are close, and the wagons still add up") {
    ingest(Harsh, "wagon_events", Harsh.of("wagon_events"))
    runWith(YardGold, affected)
    audit().blockingFailures shouldBe empty
    publish()
    numbers.foreach { case ((yard, date), (in, out, before, after, p50, _)) =>
      withClue(s"yard $yard on $date: ") {
        val expected = trueNumbers(yard, date)
        in.toDouble shouldBe expected._1.toDouble +- (3 + expected._1 * 0.03)
        out.toDouble shouldBe expected._2.toDouble +- (3 + expected._2 * 0.03)
        after.toDouble shouldBe expected._4.toDouble +- (3 + expected._4 * 0.05)
        before + in - out shouldBe after
        p50.zip(expected._5).foreach { case (a, b) => a shouldBe b +- 0.3 }
      }
    }
    table("gold.yard_dwell_daily").selectExpr("sum(inferred)").as[Long].head() should be > 0L
  }
}
