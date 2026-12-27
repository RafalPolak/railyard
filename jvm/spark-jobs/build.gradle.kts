plugins {
    id("railyard.spark-conventions")
    `java-library-distribution`
}

// The Kafka client brings its own edition of lz4. Spark has one already.
configurations.all { exclude(group = "at.yawk.lz4") }

dependencies {
    implementation(project(":domain"))
    implementation(project(":parsers"))
    implementation(project(":planner"))
    implementation(project(":spark-common"))
    // Not part of the Spark image, so it travels with our jars. What Spark has already stays out.
    implementation(libs.spark.kafka) {
        for (inSpark in listOf("scala-library", "scala-parallel-collections_2.13", "spark-tags_2.13", "jsr305")) {
            exclude(module = inSpark)
        }
        for (group in listOf("org.apache.hadoop", "org.lz4", "org.xerial.snappy", "com.github.luben", "org.slf4j")) {
            exclude(group = group)
        }
    }
    constraints { implementation(libs.spark.kafka.client) }
    testImplementation(libs.embedded.kafka)
    testImplementation(libs.h2)
    testImplementation(testFixtures(project(":spark-common")))
    // The simulator knows the truth. It brings a newer Jackson than Spark accepts, hence the enforced version.
    testImplementation(project(":simulator")) {
        // Its publishers are not needed, and their Kafka client would replace libraries of Spark
        exclude(group = "org.apache.kafka")
        exclude(group = "software.amazon.awssdk")
        // Spark brings Log4j
        exclude(group = "ch.qos.logback")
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
