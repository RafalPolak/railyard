package io.railyard.spark

import java.io.InputStream
import scala.jdk.CollectionConverters._

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.hadoop.conf.Configuration
import org.apache.iceberg.CatalogUtil
import org.apache.iceberg.io.FileIO
import org.slf4j.LoggerFactory

/** A file in the landing zone, as listed by the task that collected the work.
  *
  * @param source
  *   the partner's connection, for example `ftp_partner_a`
  */
final case class LandedFile(
    sha256: String,
    uri: String,
    source: String,
    format: String,
    schemaVersion: String
)

/** Reads landed files with Iceberg's own S3 client, so jobs need neither Hadoop's S3 support nor a second set
  * of credentials. Serializable: executors open the files themselves. Every task gets a copy with connections
  * of its own, and has to close it.
  */
final class Landing(ioClass: String, properties: Map[String, String])
    extends Serializable
    with AutoCloseable {

  @transient private lazy val io: FileIO =
    CatalogUtil.loadFileIO(ioClass, properties.asJava, new Configuration())

  /** The content of a file. Whoever opens it has to close it. */
  def open(uri: String): InputStream = io.newInputFile(uri).newStream()

  /** Gives the connections back. Harmless if there are none, or if it is called twice. */
  override def close(): Unit = io.close()

  /** Writes a file as a whole. Readers see the old one or the new one, never half of it. */
  def write(uri: String, content: Array[Byte]): Unit = {
    val stream = io.newOutputFile(uri).createOrOverwrite()
    try stream.write(content)
    finally stream.close()
  }

  /** The files a job has to work on. Files that were found broken carry a `reason` and are left out. */
  def workList(uri: String): Seq[LandedFile] = {
    val stream = open(uri)
    val list =
      try new ObjectMapper().readTree(stream)
      finally stream.close()
    val (broken, files) = list.required("files").elements().asScala.toSeq.partition(_.has("reason"))
    Landing.log.info(s"${files.size} files to work on, ${broken.size} left out as broken, from $uri")
    if (files.isEmpty) throw new NoNewData(s"no files in $uri")
    files.map { file =>
      LandedFile(
        sha256 = file.required("sha256").asText,
        uri = file.required("uri").asText,
        source = file.required("source").asText,
        format = file.required("format").asText,
        schemaVersion = file.required("schema_version").asText
      )
    }
  }
}

/** Where the landing zone is. */
object Landing {

  private val log = LoggerFactory.getLogger(classOf[Landing])

  /** On the same storage as the lake. */
  def s3(lake: LakeConfig): Landing = new Landing("org.apache.iceberg.aws.s3.S3FileIO", lake.s3Properties)
}
