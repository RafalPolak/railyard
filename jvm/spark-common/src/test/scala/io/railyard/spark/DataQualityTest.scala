package io.railyard.spark

import org.apache.spark.sql.DataFrame

class DataQualityTest extends LakeSuite {

  import spark.implicits._

  private val rules = DataQuality.rules("silver.example")

  private def locations: DataFrame = Seq(1, 2).toDF("location_id")

  private def check(rows: DataFrame): Map[String, CheckResult] =
    DataQuality
      .evaluate("silver.example", rows, rules, _ => locations)
      .map(result => result.check -> result)
      .toMap

  private type Row = (Option[Int], Option[Int], String, Option[Int], Int, Option[Int])
  private val good: Row = (Some(1), Some(5), "218124712173", Some(1), 10, Some(20))

  private def rows(values: Row*): DataFrame =
    values.toDF("id", "track", "wagon", "location", "arrived", "departed")

  test("reads rules with their severity and tolerance") {
    rules.map(_.name) should have size 6
    rules(2) shouldBe Rule("track_exists", Check.InRange("track", 1, 40), Severity.Warn, 0.5)
    rules.map(_.severity).toSet shouldBe Set(Severity.Blocking, Severity.Warn, Severity.Info)
  }

  test("good rows pass every check") {
    check(rows(good, good.copy(_1 = Some(2)))).values.filterNot(_.passed) shouldBe empty
  }

  test("each check finds its own violation") {
    val broken = Map(
      "id_present" -> Seq(good, good.copy(_1 = None)),
      "id_unique" -> Seq(good, good, good),
      "track_exists" -> Seq(good.copy(_2 = Some(41))),
      "wagon_shape" -> Seq(good.copy(_3 = "21812471217X")),
      "known_location" -> Seq(good.copy(_4 = Some(9))),
      "in_order" -> Seq(good.copy(_6 = Some(9)))
    )
    broken.foreach { case (name, values) =>
      withClue(name) {
        check(rows(values: _*)).values.filterNot(_.passed).map(_.check).toSeq shouldBe Seq(name)
      }
    }
    check(rows(good, good, good))("id_unique").observed shouldBe "2 of 3 rows"
  }

  test("a tolerance allows a share of bad rows") {
    val halfBad = check(rows(good, good.copy(_1 = Some(2), _2 = Some(99))))("track_exists")
    halfBad.passed shouldBe true
    halfBad.expected shouldBe "at most 50.0 %"
  }

  test("a missing value breaks only the check for missing values") {
    val nothing = check(rows(good.copy(_2 = None, _4 = None, _6 = None)))
    nothing.values.filterNot(_.passed) shouldBe empty
  }

  test("an empty dataset has nothing wrong with it") {
    check(rows()).values.filterNot(_.passed) shouldBe empty
  }

  test("a mistake in the rules is an error, not a passed check") {
    the[IllegalArgumentException] thrownBy DataQuality.rules("silver.nothing") should have message
      "there are no rules for silver.nothing"
    the[IllegalArgumentException] thrownBy Severity.of("FATAL") should have message "unknown severity FATAL"
    the[IllegalArgumentException] thrownBy DataQuality.rules("silver.broken") should have message
      "unknown check smells_right"
  }
}
