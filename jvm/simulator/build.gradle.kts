plugins {
    id("railyard.java-conventions")
    application
}

application { mainClass = "io.railyard.sim.Main" }

// The network and the scenarios are configuration that people edit, so they live at the top of the repository.
tasks.processResources { from(rootProject.file("../sim")) { into("sim") } }

// `installDist` produces a complete Docker build context.
distributions { main { contents { from("src/main/docker") } } }

dependencies {
    implementation(project(":domain"))
    // DispatchRequest carries Jackson annotations, so whoever uses it needs them
    api(platform(libs.jackson.bom))
    api(libs.jackson.databind)
    implementation(libs.jackson.jsr310)
    implementation(libs.jackson.yaml)
    implementation(libs.picocli)
    implementation(libs.slf4j.api)
    runtimeOnly(libs.logback)
    // One client per kind of remote system
    implementation(libs.commons.net)
    implementation(libs.jsch)
    implementation(libs.kafka.clients)
    runtimeOnly(libs.kafka.lz4)
    runtimeOnly(libs.kafka.snappy)
    runtimeOnly(libs.postgresql)
    // The DDL of the legacy database is part of the contracts
    implementation(project(":contracts"))
    implementation(platform(libs.aws.bom))
    implementation(libs.aws.s3) {
        exclude(group = "software.amazon.awssdk", module = "netty-nio-client")
        exclude(group = "software.amazon.awssdk", module = "apache-client")
        exclude(group = "software.amazon.awssdk", module = "apache5-client")
    }
    implementation(libs.aws.url.connection)

    testImplementation(testFixtures(project(":contracts")))
    testImplementation(libs.h2)
    testImplementation(libs.ftpserver)
    constraints { testImplementation(libs.mina.core) }
    testImplementation(libs.sshd.sftp)
}

// The golden scenario: checksums of every generated file. Run it after an intended change (`just golden`).
val generateGolden = tasks.register<JavaExec>("generateGolden") {
    val out = layout.buildDirectory.dir("golden")
    outputs.dir(out)
    doFirst { delete(out) }
    classpath = sourceSets.main.get().runtimeClasspath
    mainClass = application.mainClass
    args("generate", "--out", out.get().asFile.path)
}

tasks.register<Copy>("updateGolden") {
    from(generateGolden) { include("SHA256SUMS", "summary.json") }
    into(rootProject.file("../data/golden/dst_weekend"))
}
