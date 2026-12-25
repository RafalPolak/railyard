plugins {
    id("railyard.spark-conventions")
    // The Spark session and the temporary lake of LakeSuite serve the tests of the job modules too.
    `java-test-fixtures`
}

dependencies {
    testFixturesImplementation(libs.scala.library)
    testFixturesImplementation(libs.spark.sql)
    testFixturesImplementation(libs.iceberg.spark)
    testFixturesImplementation(libs.scalatest)
    testImplementation(libs.h2)
}
