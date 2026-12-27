// Compares silver and gold tables with what the simulator says really happened in a scenario (SCENARIO).
// Needs a lake that contains no other scenario for the same days: `just reset` gives you an empty one.
import java.time.{Duration, Instant}
import io.railyard.spark.{Landing, LakeConfig}

object Check {
  import spark.implicits._

  private val lake = LakeConfig.fromEnv(sys.env).fold(problem => sys.error(problem), identity)
  lake.sparkConf.filterNot(_._1 == "spark.sql.extensions").foreach { case (key, value) => spark.conf.set(key, value) }

  private val scenario = sys.env("SCENARIO")
  /** Whether partners made far more mistakes than usual. More reports are lost then, and the figures are less exact. */
  private val harsh = sys.env("DAMAGE") == "harsh"
  private val slack = if (harsh) 3 else 1

  private def truth(name: String): Seq[Map[String, String]] = {
    val stream = Landing.s3(lake).open(s"s3://railyard-truth/$scenario/$name.csv")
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
      check(s"silver has at least ${100 - slack} % of the wagon events", if (missing.size < days.size * slack / 100) Nil else Seq(missing.size))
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
      .selectExpr("wagon_no", "nvl(type_code, '?')", "nvl(payload_t, 0)", "nvl(keeper_code, '?')", "nvl(maintenance_status, '?')")
      .as[(String, String, Double, String, String)].collect().toSet
    println(s"fleet: ${found.size} wagons in silver, ${real.size} in truth")
    Seq(check("every wagon is what it is, and nobody else is there", (real diff found) ++ (found diff real)))
  }

  def consignments(): Seq[Boolean] = {
    val real = truth("consignments").map { row =>
      (row("wagon_no"), row("origin_location_id").toInt, row("destination_location_id").toInt, Instant.parse(row("released_at")))
    }.toSet
    val found = spark.table("lake.silver.consignment")
      .select("wagon_no", "origin_id", "destination_id", "released_at").as[(String, Int, Int, Instant)].collect().toSet
    println(s"consignments: ${found.size} in silver, ${real.size} in truth")
    Seq(check("every wagon goes where its papers say", (real diff found) ++ (found diff real)))
  }

  // --- Gold ---

  private val days = Seq("2026-03-27", "2026-03-28", "2026-03-29")

  private def off(found: Double, real: Double, atMost: Double) = (found - real).abs > atMost

  /** Some reports got lost on purpose, so the numbers of the yards are close and not equal. */
  def yards(): Seq[Boolean] = {
    val stays = truth("yard_visits").map { row =>
      (row("location_id").toInt, Instant.parse(row("arrived_at")), Option(row("departed_at")).filter(_.nonEmpty).map(Instant.parse(_)))
    }
    val rows = spark.table("lake.gold.yard_dwell_daily").where($"day".isin(days: _*))
      .selectExpr("location_id", "string(day)", "wagons_in", "wagons_out", "stock_end", "dwell_p50_h")
      .as[(Int, String, Long, Long, Long, Option[Double])].collect().toSeq
    val wrong = rows.flatMap { case (yard, day, in, out, stock, median) =>
      val from = Instant.parse(s"${day}T00:00:00Z")
      val to = from.plusSeconds(86400)
      val here = stays.filter(_._1 == yard)
      val arrived = here.count { case (_, at, _) => !at.isBefore(from) && at.isBefore(to) }
      val left = here.filter(_._3.exists(at => !at.isBefore(from) && at.isBefore(to)))
      val stayed = here.count { case (_, at, gone) => at.isBefore(to) && !gone.exists(_.isBefore(to)) }
      val hours = left.map(stay => Duration.between(stay._2, stay._3.get).toSeconds / 3600.0).sorted
      println(f"yard $yard on $day: $in%4d in ($arrived%4d), $out%4d out (${left.size}%4d), $stock%4d there ($stayed%4d), median ${median.getOrElse(0.0)}%.2f h")
      Seq(
        off(in.toDouble, arrived.toDouble, 3 + arrived * 0.03 * slack), off(out.toDouble, left.size.toDouble, 3 + left.size * 0.03 * slack),
        off(stock.toDouble, stayed.toDouble, 3 + stayed * 0.05 * slack),
        hours.nonEmpty && median.forall(off(_, hours(hours.size / 2), 0.3 * slack))
      ).zip(Seq("in", "out", "stock", "median")).collect { case (true, what) => s"$what at yard $yard on $day" }
    }
    Seq(
      check("every yard has every day", if (rows.size == 9) Nil else Seq(rows.size)),
      check("wagons, stock and dwell times of the yards are close to the real ones", wrong)
    )
  }

  def punctuality(): Seq[Boolean] = {
    val terminus = truth("trains").map(row => row("train_uid") -> row("terminus_location_id")).toMap
    val passings = truth("train_running")
    val cancelled = passings.filter(_("event_type") == "CANCELLED").map(_("train_uid")).toSet
    val arrived = passings.filter(row => row("event_type") == "ARRIVAL" && terminus(row("train_uid")) == row("location_id"))
      .map(row => row("train_uid") -> row("delay_s").toLong).toMap
    val real = terminus.keySet.map { train =>
      if (cancelled(train)) (train, "CANCELLED", None: Option[Long])
      else (train, if (arrived.contains(train)) "RAN" else "UNKNOWN", arrived.get(train))
    }
    val found = spark.table("lake.gold.train_punctuality").where($"service_date".isin(days: _*))
      .select("train_uid", "outcome", "delay_s").as[(String, String, Option[Long])].collect().toSet
    println(s"punctuality: ${found.count(_._2 == "RAN")} trains arrived, ${arrived.values.count(_ <= 300)} of them on time")
    Seq(check("every train has its real outcome and delay", (real diff found) ++ (found diff real)))
  }

  def causes(): Seq[Boolean] = {
    // What a train has lost at a place, net of what it caught up on the way there
    val gained = truth("train_running").filter(_("delay_s").nonEmpty).groupBy(_("train_uid")).toSeq.flatMap { case (train, passings) =>
      val along = passings.sortBy(row => (row("stop_seq").toInt, row("actual_ts")))
      val delay = along.map(_("delay_s").toLong)
      along.zip(delay.zip(0L +: delay)).map { case (row, (now, before)) => (train, row("location_id").toInt) -> math.max(now - before, 0L) }
    }.groupMapReduce(_._1)(_._2)(_ + _)
    // Where a train has caught up more than it lost, there is no delay to explain.
    val incidents = truth("delay_incidents").filter(row => row("seconds").toInt >= 180 && gained.getOrElse((row("train_uid"), row("location_id").toInt), 0L) > 0)
    val (waited, own) = incidents.partition(_("culprit_train_uid").nonEmpty)
    def seconds(rows: Seq[Map[String, String]]) = rows.groupMapReduce(row => (row("train_uid"), row("location_id").toInt))(_("seconds").toDouble)(_ + _)
    val (ownSeconds, waitedSeconds) = (seconds(own), seconds(waited))
    val rows = spark.table("lake.gold.delay_cause").where($"service_date".isin(days: _*))
    // Two causes at one place share what was lost there, so compare by place
    val real = own.map(row => (row("train_uid"), row("location_id").toInt)).toSet
    val found = rows.where("kind = 'PRIMARY' AND cause_group <> 'UNATTRIBUTED'").groupBy("train_uid", "location_id").agg(org.apache.spark.sql.functions.sum("seconds"))
      .as[(String, Int, Double)].collect().map(row => (row._1, row._2) -> row._3).toMap
    val culprits = rows.where("kind = 'SECONDARY' AND culprit_train_uid IS NOT NULL").select("train_uid", "culprit_train_uid").distinct().as[(String, String)].collect().toSet
    val realCulprits = waited.map(row => (row("train_uid"), row("culprit_train_uid"))).toSet
    println(f"causes: ${found.values.sum / 60}%.0f minutes explained, ${(culprits & realCulprits).size} of ${realCulprits.size} late connections traced")
    Seq(
      check("every delay is explained where it happened", (real diff found.keySet) ++ (found.keySet diff real)),
      // If a train has also waited there for another one, only a part of the lost time is its own.
      check("to the minute", real.intersect(found.keySet).filter { place =>
        off(found(place), gained(place) * ownSeconds(place) / (ownSeconds(place) + waitedSeconds.getOrElse(place, 0.0)), 60)
      }),
      check("waiting trains waited for the right train", if ((culprits & realCulprits).size >= realCulprits.size * 0.8) Nil else realCulprits diff culprits)
    )
  }

  /** Only one scenario has it: the train describer has changed its messages on the way. */
  def drift(): Seq[Boolean] = {
    val versions = spark.table("lake.bronze.train_running").select("_schema_version").distinct().as[String].collect().toSet
    val expected = if (scenario == "schema_drift") Set("1", "2") else Set("1")
    Seq(check(s"messages came in version ${expected.mkString(" and ")}", (versions diff expected) ++ (expected diff versions)))
  }

  /** What we said on Saturday morning, and what happened. Only the golden suite asks for forecasts. */
  def forecasts(): Seq[Boolean] = if (sys.env("FORECASTS") != "yes") Nil else {
    val at = Instant.parse("2026-03-28T10:00:00Z")
    val said = spark.table("lake.gold.wagon_eta").where($"as_of" === java.sql.Timestamp.from(at) && $"eta_ts".isNotNull)
      .select("wagon_no", "eta_ts").as[(String, Instant)].collect().toMap
    val errors = truth("consignments")
      .filter(row => Instant.parse(row("released_at")).isBefore(at) && row("arrived_at").nonEmpty && Instant.parse(row("arrived_at")).isAfter(at))
      .flatMap(row => said.get(row("wagon_no")).map(eta => Duration.between(Instant.parse(row("arrived_at")), eta).abs.toMinutes)).sorted
    val right = errors.count(_ <= 60).toDouble / errors.size
    println(f"forecasts: ${errors.size} wagons have arrived since, median ${errors(errors.size / 2)} min off, ${right * 100}%.0f percent within an hour")
    Seq(
      check("enough wagons to judge", if (errors.size > 300) Nil else Seq(errors.size)),
      check("half of the forecasts are off by a quarter of an hour at most", Seq(errors(errors.size / 2)).filter(_ > 15)),
      check("three of four are right within an hour", Seq(right).filter(_ < 0.75))
    )
  }
}

val passed = (Check.wagons() ++ Check.trains() ++ Check.delays() ++ Check.running() ++ Check.fleet() ++
  Check.yards() ++ Check.punctuality() ++ Check.causes() ++ Check.consignments() ++ Check.drift() ++ Check.forecasts()).forall(identity)
println(if (passed) "\nLAKE CHECK PASSED" else "\nLAKE CHECK FAILED")
System.exit(if (passed) 0 else 1)
