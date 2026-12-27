// Every Java module: Java 21, JUnit + jqwik, formatting, comments, and the 95 % coverage gate (ADR-0010).
plugins {
    `java-library`
    checkstyle
    jacoco
    id("com.diffplug.spotless")
}

val libs = the<VersionCatalogsExtension>().named("libs")
fun version(alias: String) = libs.findVersion(alias).get().requiredVersion
fun library(alias: String) = libs.findLibrary(alias).get()

java { toolchain { languageVersion = JavaLanguageVersion.of(21) } }

dependencies {
    testImplementation(platform(library("junit-bom")))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testImplementation(library("assertj"))
    testImplementation(library("jqwik"))
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.withType<JavaCompile>().configureEach {
    options.encoding = "UTF-8"
    options.compilerArgs.addAll(listOf("-Xlint:all", "-Werror"))
}

tasks.test {
    useJUnitPlatform()
    // Test classes run side by side, the tests of one class one after the other.
    systemProperty("junit.jupiter.execution.parallel.enabled", true)
    systemProperty("junit.jupiter.execution.parallel.mode.default", "same_thread")
    systemProperty("junit.jupiter.execution.parallel.mode.classes.default", "concurrent")
}

// config/checkstyle/checkstyle.xml: whatever others can use is explained. The name of a test says enough.
checkstyle { toolVersion = version("checkstyle") }

tasks.withType<Checkstyle>().matching { it.name != "checkstyleMain" }.configureEach { enabled = false }

jacoco { toolVersion = version("jacoco") }

tasks.jacocoTestReport {
    dependsOn(tasks.test)
    reports { xml.required = true }
}

tasks.jacocoTestCoverageVerification {
    dependsOn(tasks.test)
    violationRules {
        rule {
            for (kind in listOf("LINE", "BRANCH")) {
                limit {
                    counter = kind
                    minimum = "0.95".toBigDecimal()
                }
            }
        }
    }
}

tasks.check { dependsOn(tasks.jacocoTestReport, tasks.jacocoTestCoverageVerification) }

spotless { java { palantirJavaFormat(version("palantir")) } }
