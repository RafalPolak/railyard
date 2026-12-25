plugins {
    id("railyard.spark-conventions")
    `java-library-distribution`
}

dependencies {
    implementation(project(":domain"))
    implementation(project(":parsers"))
    implementation(project(":spark-common"))
    testImplementation(testFixtures(project(":spark-common")))
    // The simulator knows the truth. It brings a newer Jackson than Spark accepts, hence the enforced version.
    testImplementation(project(":simulator")) {
        // Its publishers are not needed, and their Kafka client would replace libraries of Spark
        exclude(group = "org.apache.kafka")
        exclude(group = "software.amazon.awssdk")
    }
    testImplementation(enforcedPlatform("com.fasterxml.jackson:jackson-bom:${libs.versions.spark.jackson.get()}"))
    testImplementation(libs.scalacheck)
    testImplementation(libs.scalatestplus.scalacheck)
}

// `installDist` produces the Docker build context: our jars only, because Spark is in the base image.
distributions {
    main {
        contents {
            from("src/main/docker")
            exclude("**/scala-library*.jar")
        }
    }
}
