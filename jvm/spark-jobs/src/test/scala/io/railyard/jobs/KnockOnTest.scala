package io.railyard.jobs

import io.railyard.jobs.KnockOn.{Cause, Part}
import org.scalacheck.Gen
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks

class KnockOnTest extends AnyFunSuite with Matchers with ScalaCheckPropertyChecks {

  private val locomotive = Cause("61", "ROLLING_STOCK", "RU")
  private val signal = Cause("21", "INFRASTRUCTURE", "IM")
  private val waiting = Cause("91", "SECONDARY", "RU")

  private def primary(train: String, cause: Cause, seconds: Double) = Part(train, 1, cause, seconds, None)
  private def waited(train: String, seconds: Double, whom: String) =
    Part(train, 1, waiting, seconds, Some(whom))

  /** Root cause to seconds, for one train. */
  private def roots(train: String, parts: Part*): Map[Cause, Double] =
    KnockOn.trace(parts).filter(_.part.train == train).groupMapReduce(_.root)(_.seconds)(_ + _)

  test("a primary delay is its own root cause") {
    roots("A", primary("A", signal, 300)) shouldBe Map(signal -> 300.0)
  }

  test("a chain leads back to what started it") {
    roots("C", primary("A", locomotive, 1800), waited("B", 900, "A"), waited("C", 600, "B")) shouldBe
      Map(locomotive -> 600.0)
  }

  test("a train that was late for two reasons passes both on, in proportion") {
    roots("B", primary("A", locomotive, 900), primary("A", signal, 300), waited("B", 400, "A")) shouldBe
      Map(locomotive -> 300.0, signal -> 100.0)
  }

  test("without knowing the other train, or its delay, it stays a late connection") {
    roots("B", waited("B", 400, "ghost")) shouldBe Map(waiting -> 400.0)
    roots("B", Part("B", 1, waiting, 400, None)) shouldBe Map(waiting -> 400.0)
  }

  test("trains that wait for each other do not go round in circles") {
    val circle = Seq(waited("A", 300, "B"), waited("B", 300, "A"))
    KnockOn.trace(circle).map(_.root).distinct shouldBe Seq(waiting)
    roots("A", circle :+ primary("B", signal, 300): _*).keySet should contain(signal)
  }

  test("a very long chain ends somewhere") {
    val chain = primary("T0", signal, 600) +: (1 to 9).map(n => waited(s"T$n", 600, s"T${n - 1}"))
    roots("T5", chain: _*) shouldBe Map(signal -> 600.0)
    roots("T9", chain: _*) shouldBe Map(waiting -> 600.0)
  }

  test("whatever waits for whatever, no second is lost or invented") {
    val trains = Gen.choose(0, 6).map(n => s"T$n")
    val part = for {
      train <- trains
      cause <- Gen.oneOf(locomotive, signal, waiting)
      seconds <- Gen.choose(1, 5000)
      whom <- trains
    } yield Part(train, 1, cause, seconds.toDouble, Option.when(cause == waiting)(whom))
    forAll(Gen.listOf(part)) { parts =>
      val traced = KnockOn.trace(parts)
      parts.distinct.foreach { one =>
        val copies = parts.count(_ == one)
        traced.filter(_.part == one).map(_.seconds).sum shouldBe (one.seconds * copies +- 0.001)
      }
      traced.foreach(_.seconds should be >= 0.0)
    }
  }
}
