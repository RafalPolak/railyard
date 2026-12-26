// Compares the silver tables with what the simulator says really happened in the golden scenario.
// Needs a lake that contains no other scenario for the same days: `just reset` gives you an empty one.
import java.time.{Duration, Instant}
import io.railyard.spark.{Landing, LakeConfig}

object Check {
  import spark.implicits._

  private val lake = LakeConfig.fromEnv(sys.env).fold(problem => sys.error(problem), identity)
  lake.sparkConf.filterNot(_._1 == "spark.sql.extensions").foreach { case (key, value) => spark.conf.set(key, value) }

  private def truth(name: String): Seq[Map[String, String]] = {
    val stream = Landing.s3(lake).open(s"s3://railyard-truth/dst_weekend/$name.csv")
    val lines = try scala.io.Source.fromInputStream(stream, "UTF-8").getLines().toVector finally stream.close()
    val header = lines.head.split(",", -1)
    lines.tail.map(line => header.zip(line.split(",", -1)).toMap)
  }

  private def check(what: String, problems: Iterable[Any]): Boolean = {
    println(if (problems.isEmpty) s"ok      $what" else s"FAILED  $what: ${problems.size}, e.g. ${problems.take(3).mkString("; ")}")
    problems.isEmpty
  }

  private type Key = (String, String, Int)
  private def near(at: Instant, others: Seq[Instant]) = others.exists(o => Duration.between(at, o).abs.toSeconds <= 90)

  def wagons(): Seq[Boolean] = {
    val real: Map[Key, Seq[Instant]] = truth("wagon_events")
      .groupMap(row => (row("wagon_no"), row("event_type"), row("location_id").toInt))(row => Instant.parse(row("event_ts")))
    val days = real.values.flatten
    val found: Map[Key, Seq[Instant]] = spark.table("lake.silver.wagon_event")
      .where($"event_ts".between(java.sql.Timestamp.from(days.min), java.sql.Timestamp.from(days.max)))
      .select("wagon_no", "event_type", "location_id", "event_ts").as[(String, String, Int, Instant)].collect().toSeq
      .groupMap(row => (row._1, row._2, row._3))(_._4)
    val spoiled = truth("faults").filter(row => Set("INVALID_CHECK_DIGIT", "UNKNOWN_LOCATION", "LATE")(row("fault"))).map(_("subject")).toSet
    val invented = for ((key, times) <- found.toSeq; at <- times if !near(at, real.getOrElse(key, Nil))) yield (key, at)
    val missing = for ((key, times) <- real.toSeq; at <- times if !near(at, found.getOrElse(key, Nil))) yield s"${key._1} ${key._2} $at"
    println(s"wagon events: ${found.values.map(_.size).sum} in silver, ${real.values.map(_.size).sum} in truth, ${missing.size} missing")
    Seq(
      check("no wagon event is invented", invented),
      check("no wagon event is missing without an injected fault", missing.filterNot(spoiled)),
      check("silver has at least 99 % of the wagon events", if (missing.size < days.size / 100) Nil else Seq(missing.size))
    )
  }

  def trains(): Seq[Boolean] = {
    val real = truth("trains").map(row => row("train_uid") -> Instant.parse(row("planned_departure"))).toSet
    val found = spark.table("lake.silver.schedule_effective")
      .where($"seq" === 1 && $"service_date".between("2026-03-27", "2026-03-29"))
      .select("train_uid", "planned_departure_ts").as[(String, Instant)].collect().toSet
    println(s"trains: ${found.size} in silver, ${real.size} in truth")
    Seq(check("the planned trains are the real ones, to the second", (real diff found) ++ (found diff real)))
  }

  def delays(): Seq[Boolean] = {
    val real = truth("delay_incidents").filter(_("seconds").toInt >= 180).map { row =>
      (row("train_uid"), row("location_id").toInt, row("cause_seq").toInt, Math.round(row("seconds").toInt / 60.0).toInt, row("cause_code"))
    }.toSet
    val found = spark.table("lake.silver.delay_report")
      .where($"is_latest" && $"service_date".between("2026-03-27", "2026-03-29"))
      .select("train_uid", "location_id", "cause_seq", "minutes", "cause_code").as[(String, Int, Int, Int, String)].collect().toSet
    println(s"delays: ${found.size} in silver, ${real.size} in truth")
    Seq(check("after all corrections the right cause is blamed", (real diff found) ++ (found diff real)))
  }

  def running(): Seq[Boolean] = {
    val real = truth("train_running").map { row =>
      val delay = if (row("event_type") == "CANCELLED") None else Some(row("delay_s").toLong)
      (row("train_uid"), row("location_id").toInt, row("event_type"), Instant.parse(row("actual_ts")), delay)
    }.toSet
    val found = spark.table("lake.silver.train_running")
      .where($"service_date".between("2026-03-27", "2026-03-29"))
      .select("train_uid", "location_id", "event_type", "actual_ts", "delay_s").as[(String, Int, String, Instant, Option[Long])].collect().toSet
    println(s"passings: ${found.size} in silver, ${real.size} in truth")
    Seq(check("every train passed when and as late as it really did", (real diff found) ++ (found diff real)))
  }

  def fleet(): Seq[Boolean] = {
    // Wagons that were scrapped before anybody read the database have never existed for us.
    val real = truth("fleet").filterNot(_("deleted").toBoolean).map { row =>
      (row("wagon_no"), row("type_code"), row("payload_t").toDouble, row("keeper_code"), row("status"))
    }.toSet
    val found = spark.table("lake.silver.dim_wagon").where("is_current AND NOT is_deleted")
      .select("wagon_no", "type_code", "payload_t", "keeper_code", "maintenance_status")
      .as[(String, String, Double, String, String)].collect().toSet
    println(s"fleet: ${found.size} wagons in silver, ${real.size} in truth")
    Seq(check("every wagon is what it is, and nobody else is there", (real diff found) ++ (found diff real)))
  }
}

val passed = (Check.wagons() ++ Check.trains() ++ Check.delays() ++ Check.running() ++ Check.fleet()).forall(identity)
println(if (passed) "\nLAKE CHECK PASSED" else "\nLAKE CHECK FAILED")
System.exit(if (passed) 0 else 1)
