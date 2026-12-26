import org.scoverage.CoverageType
import org.scoverage.ScoverageExtension

// Every Scala module: Scala 2.13 on Java 21, ScalaTest, formatting, and the 95 % coverage gate.
plugins {
    scala
    id("org.scoverage")
    id("com.diffplug.spotless")
}

val libs = the<VersionCatalogsExtension>().named("libs")
fun version(alias: String) = libs.findVersion(alias).get().requiredVersion
fun library(alias: String) = libs.findLibrary(alias).get()

java { toolchain { languageVersion = JavaLanguageVersion.of(21) } }

dependencies {
    implementation(library("scala-library"))
    testImplementation(library("scalatest"))
    testRuntimeOnly(library("scalatest-runner"))
    testRuntimeOnly(platform(library("junit-bom")))
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.withType<ScalaCompile>().configureEach {
    scalaCompileOptions.additionalParameters =
        listOf("-deprecation", "-feature", "-unchecked", "-Xlint", "-Werror")
}

tasks.test {
    useJUnitPlatform { includeEngines("scalatest") }
    // Results from the build cache would come without the measurements of scoverage, see below
    outputs.cacheIf("coverage is measured while the tests run") { false }
}

configure<ScoverageExtension> {
    scoverageScalaVersion = version("scala")
    scoverageVersion = version("scoverage")
    for (kind in listOf(CoverageType.Statement, CoverageType.Branch)) {
        checks.add(
            ScoverageExtension.CheckConfig().apply {
                coverageType = kind
                minimumRate = "0.95".toBigDecimal()
            },
        )
    }
}

// Gradle does not know that these tasks read what the tests have measured. If only the tests change, it would take the old
// report, and the gate would judge coverage that is not there any more.
tasks.matching { it.name in setOf("reportTestScoverage", "reportScoverage", "checkScoverage") }.configureEach {
    outputs.upToDateWhen { false }
    outputs.cacheIf("measurements are not an input") { false }
}

tasks.check { dependsOn(tasks.named("reportScoverage"), tasks.named("checkScoverage")) }

spotless { scala { scalafmt(version("scalafmt")).configFile(rootProject.file(".scalafmt.conf")) } }
