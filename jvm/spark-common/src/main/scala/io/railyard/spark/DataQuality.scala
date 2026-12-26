package io.railyard.spark

import scala.jdk.CollectionConverters._

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper
import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions
import org.apache.spark.sql.functions._

/** How bad it is when a check fails. */
sealed abstract class Severity(val name: String)

object Severity {

  /** Stops the pipeline: nobody downstream should see this data. */
  case object Blocking extends Severity("BLOCKING")
  case object Warn extends Severity("WARN")
  case object Info extends Severity("INFO")

  def of(name: String): Severity =
    List(Blocking, Warn, Info)
      .find(_.name == name)
      .getOrElse(throw new IllegalArgumentException(s"unknown severity $name"))
}

/** A statement about a dataset. Each one counts the rows that break it. */
sealed trait Check

object Check {
  final case class NotNull(column: String) extends Check

  /** @param where
    *   an SQL condition, to look only at some of the rows
    */
  final case class Unique(columns: Seq[String], where: Option[String] = None) extends Check
  final case class InRange(column: String, min: Double, max: Double) extends Check
  final case class Matches(column: String, regex: String) extends Check

  /** Every value exists in a table of the reference data. */
  final case class References(column: String, table: String, key: String) extends Check

  /** Nothing gets lost or appears from nowhere: per key, `sum` adds up to `equals`, give or take `within`.
    *
    * @param equals
    *   a column that has the same value in all rows of a key
    */
  final case class Conservation(key: String, sum: String, equals: String, within: Double) extends Check

  /** An SQL condition that must hold for every row, for rules that fit nowhere else. */
  final case class Holds(condition: String) extends Check
}

/** @param tolerance
  *   the share of rows that may break the check, from 0 to 1
  */
final case class Rule(name: String, check: Check, severity: Severity, tolerance: Double)

final case class CheckResult(
    dataset: String,
    check: String,
    severity: Severity,
    passed: Boolean,
    observed: String,
    expected: String
)

object DataQuality {

  /** Reads the rules of a dataset from `dq/<dataset>.yaml` on the class path. Thresholds are configuration,
    * not code.
    */
  def hasRules(dataset: String): Boolean = getClass.getResource(s"/dq/$dataset.yaml") != null

  def rules(dataset: String): Seq[Rule] = {
    val resource = s"/dq/$dataset.yaml"
    val stream = Option(getClass.getResourceAsStream(resource))
      .getOrElse(throw new IllegalArgumentException(s"there are no rules for $dataset"))
    try new YAMLMapper().readTree(stream).elements().asScala.map(rule).toSeq
    finally stream.close()
  }

  private def rule(node: JsonNode): Rule = {
    def text(name: String): String = node.required(name).asText
    val check = text("type") match {
      case "not_null" => Check.NotNull(text("column"))
      case "unique"   =>
        val columns = node.required("columns").elements().asScala.map(_.asText).toSeq
        Check.Unique(columns, Option(node.get("where")).map(_.asText))
      case "in_range" =>
        Check.InRange(text("column"), node.required("min").asDouble, node.required("max").asDouble)
      case "matches"      => Check.Matches(text("column"), text("regex"))
      case "references"   => Check.References(text("column"), text("table"), text("key"))
      case "conservation" =>
        Check.Conservation(text("key"), text("sum"), text("equals"), node.required("within").asDouble)
      case "holds" => Check.Holds(text("condition"))
      case other   => throw new IllegalArgumentException(s"unknown check $other")
    }
    Rule(text("name"), check, Severity.of(text("severity")), node.path("tolerance").asDouble(0))
  }

  /** Applies the rules to the rows. All of them, even after a failure: whoever investigates wants the whole
    * picture. However many rules look at single rows, the data is read once for all of them.
    */
  def evaluate(
      dataset: String,
      rows: DataFrame,
      rules: Seq[Rule],
      lookup: String => DataFrame
  ): Seq[CheckResult] = {
    val perRow = rules.flatMap(rule => brokenBy(rule.check).map(rule.name -> _))
    val counts = perRow.map { case (_, broken) => coalesce(sum(when(broken, 1L)), lit(0L)) }
    val totals = rows.agg(count(lit(1)), counts: _*).head()
    val total = totals.getLong(0)
    val violations = perRow.zipWithIndex.map { case ((name, _), i) => name -> totals.getLong(i + 1) }.toMap

    rules.map { rule =>
      val broken = violations.getOrElse(rule.name, acrossRows(rows, rule.check, lookup))
      val share = if (total == 0) 0.0 else broken.toDouble / total
      CheckResult(
        dataset,
        rule.name,
        rule.severity,
        passed = share <= rule.tolerance,
        observed = s"$broken of $total rows",
        expected = if (rule.tolerance == 0) "0 rows" else s"at most ${rule.tolerance * 100} %"
      )
    }
  }

  /** For checks that need only the row itself: true where it breaks the check. NULL breaks only NotNull, the
    * other checks speak about values that exist.
    */
  private def brokenBy(check: Check): Option[Column] = check match {
    case Check.NotNull(column)           => Some(col(column).isNull)
    case Check.InRange(column, min, max) => Some(!col(column).between(min, max))
    case Check.Matches(column, regex)    => Some(!col(column).rlike(regex))
    case Check.Holds(condition)          => Some(!expr(condition))
    case _                               => None
  }

  private def acrossRows(rows: DataFrame, check: Check, lookup: String => DataFrame): Long = check match {
    case Check.Unique(columns, where) =>
      val some = where.fold(rows)(rows.where)
      some.count() - some.select(columns.map(col): _*).distinct().count()
    case Check.References(column, table, key) =>
      val known = lookup(table).select(col(key).as("known_key")).distinct()
      rows.where(col(column).isNotNull).join(known, col(column) === col("known_key"), "left_anti").count()
    case Check.Conservation(key, sum, equals, within) =>
      rows
        .groupBy(key)
        .agg(functions.sum(sum).as("total"), max(equals).as("expected"))
        .where(abs(col("total") - col("expected")) > within)
        .count()
    case perRow => throw new IllegalStateException(s"$perRow looks at single rows")
  }
}
