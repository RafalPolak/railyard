package io.railyard.spark

import java.util.concurrent.ConcurrentHashMap

import scala.jdk.CollectionConverters._

/** What the job in this JVM has read and written so far, for its result line. Airflow passes it on
  * (ADR-0015).
  *
  * One container runs one job, so one notebook for the whole JVM is enough, and no job has to carry it
  * around. Names have the form `system:table`, for example `lake:silver.wagon_event`.
  */
object Lineage {

  private val read = ConcurrentHashMap.newKeySet[String]()
  private val written = ConcurrentHashMap.newKeySet[String]()

  /** Somebody is about to read a table. */
  def reads(system: String, name: String): Unit = {
    read.add(s"$system:$name")
    ()
  }

  /** Somebody is about to write a table. */
  def writes(system: String, name: String): Unit = {
    written.add(s"$system:$name")
    ()
  }

  /** Everything read so far, each once, in alphabetical order. */
  def inputs: Seq[String] = read.asScala.toSeq.sorted

  /** Everything written so far. */
  def outputs: Seq[String] = written.asScala.toSeq.sorted

  /** For tests, where many jobs share one JVM. */
  private[spark] def forget(): Unit = {
    read.clear()
    written.clear()
  }
}
