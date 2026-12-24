// Packages /contracts as resources. The checker is a test fixture: only tests judge files against the contracts today.
plugins {
    id("railyard.java-conventions")
    `java-test-fixtures`
}

tasks.processResources { from(rootProject.file("../contracts")) { into("contracts") } }

dependencies {
    testFixturesApi(platform(libs.jackson.bom))
    testFixturesApi(libs.jackson.databind)
    testFixturesImplementation(libs.json.schema)
    testRuntimeOnly(libs.slf4j.simple)
}
