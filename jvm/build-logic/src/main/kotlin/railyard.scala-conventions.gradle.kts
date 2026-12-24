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

tasks.test { useJUnitPlatform { includeEngines("scalatest") } }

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

tasks.check { dependsOn(tasks.named("reportScoverage"), tasks.named("checkScoverage")) }

spotless { scala { scalafmt(version("scalafmt")).configFile(rootProject.file(".scalafmt.conf")) } }
