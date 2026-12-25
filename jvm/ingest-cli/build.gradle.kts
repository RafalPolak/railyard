plugins {
    id("railyard.java-conventions")
    application
}

application { mainClass = "io.railyard.ingest.Main" }

distributions { main { contents { from("src/main/docker") } } }

dependencies {
    implementation(project(":parsers"))
    implementation(project(":contracts"))
    implementation(platform(libs.jackson.bom))
    implementation(libs.jackson.databind)
    implementation(libs.picocli)
    implementation(platform(libs.aws.bom))
    implementation(libs.aws.s3) {
        exclude(group = "software.amazon.awssdk", module = "netty-nio-client")
        exclude(group = "software.amazon.awssdk", module = "apache-client")
        exclude(group = "software.amazon.awssdk", module = "apache5-client")
    }
    implementation(libs.aws.url.connection)
    implementation(libs.slf4j.api)
    runtimeOnly(libs.slf4j.simple)
}
