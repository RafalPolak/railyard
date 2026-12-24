package io.railyard.spark

import org.scalatest.EitherValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class LakeConfigTest extends AnyFunSuite with Matchers with EitherValues {

  private val env = Map(
    "LAKE_CATALOG_URI" -> "jdbc:postgresql://db/iceberg_catalog",
    "LAKE_CATALOG_USER" -> "iceberg",
    "LAKE_CATALOG_PASSWORD" -> "s3cret",
    "LAKE_WAREHOUSE" -> "s3://railyard-lake/warehouse"
  )

  test("builds the catalog configuration from the environment") {
    val conf = LakeConfig.fromEnv(env).value.sparkConf
    conf("spark.sql.catalog.lake.uri") shouldBe "jdbc:postgresql://db/iceberg_catalog"
    conf("spark.sql.catalog.lake.jdbc.password") shouldBe "s3cret"
    conf("spark.sql.session.timeZone") shouldBe "UTC"
  }

  test("uses path-style access only with a custom endpoint") {
    val real = LakeConfig.fromEnv(env).value.sparkConf
    real.keys.filter(_.contains(".s3.")) shouldBe empty

    val emulator = LakeConfig.fromEnv(env + ("LAKE_S3_ENDPOINT" -> "http://seaweedfs:8333")).value.sparkConf
    emulator("spark.sql.catalog.lake.s3.endpoint") shouldBe "http://seaweedfs:8333"
    emulator("spark.sql.catalog.lake.s3.path-style-access") shouldBe "true"
  }

  test("names every missing variable") {
    LakeConfig.fromEnv(env - "LAKE_CATALOG_URI" - "LAKE_WAREHOUSE").left.value shouldBe
      "missing environment variables: LAKE_CATALOG_URI, LAKE_WAREHOUSE"
  }

  test("does not print the password") {
    LakeConfig.fromEnv(env).value.toString should not include "s3cret"
  }
}
