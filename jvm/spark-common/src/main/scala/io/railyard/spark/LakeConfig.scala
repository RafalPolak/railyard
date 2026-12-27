package io.railyard.spark

/** Connection to the lakehouse: Iceberg tables on S3-compatible storage, JDBC catalog on Postgres.
  *
  * [[sparkConf]] is the configuration proven by Spike A. Jobs build their session from it and set nothing
  * about the lake themselves.
  */
final case class LakeConfig(
    catalogUri: String,
    catalogUser: String,
    catalogPassword: String,
    warehouse: String,
    s3Endpoint: Option[String]
) {

  /** For Iceberg's S3 client. A custom endpoint means an S3 emulator, which has no per-bucket host names. */
  def s3Properties: Map[String, String] =
    s3Endpoint.fold(Map.empty[String, String]) { url =>
      Map("s3.endpoint" -> url, "s3.path-style-access" -> "true")
    }

  /** What a Spark session needs to know. It contains the password, so nobody may print it. */
  def sparkConf: Map[String, String] = {
    val catalog = s"spark.sql.catalog.${LakeConfig.Catalog}"
    Map(
      "spark.sql.session.timeZone" -> "UTC",
      "spark.sql.extensions" -> "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
      catalog -> "org.apache.iceberg.spark.SparkCatalog",
      s"$catalog.type" -> "jdbc",
      s"$catalog.uri" -> catalogUri,
      s"$catalog.jdbc.user" -> catalogUser,
      s"$catalog.jdbc.password" -> catalogPassword,
      s"$catalog.jdbc.schema-version" -> "V1",
      s"$catalog.warehouse" -> warehouse,
      s"$catalog.io-impl" -> "org.apache.iceberg.aws.s3.S3FileIO"
    ) ++ s3Properties.map { case (key, value) => s"$catalog.$key" -> value }
  }

  /** Never let the password reach a log line. */
  override def toString: String = s"LakeConfig($catalogUri, $catalogUser, ***, $warehouse, $s3Endpoint)"
}

/** Where the connection comes from: the environment of the container. */
object LakeConfig {

  /** Catalog name in SQL: `lake.silver.wagon_event`. */
  val Catalog = "lake"

  /** Reads the environment Airflow injects into job containers. Reports every missing variable at once. */
  def fromEnv(env: Map[String, String]): Either[String, LakeConfig] = {
    val missing = Required.filterNot(env.contains)
    Either.cond(
      missing.isEmpty,
      LakeConfig(
        catalogUri = env("LAKE_CATALOG_URI"),
        catalogUser = env("LAKE_CATALOG_USER"),
        catalogPassword = env("LAKE_CATALOG_PASSWORD"),
        warehouse = env("LAKE_WAREHOUSE"),
        s3Endpoint = env.get("LAKE_S3_ENDPOINT")
      ),
      s"missing environment variables: ${missing.mkString(", ")}"
    )
  }

  private val Required =
    List("LAKE_CATALOG_URI", "LAKE_CATALOG_USER", "LAKE_CATALOG_PASSWORD", "LAKE_WAREHOUSE")
}
