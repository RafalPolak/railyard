// For modules whose rules everything else relies on. Coverage says that a line has run. PIT says whether a test would
// notice if the line were wrong: it changes the code in small ways and counts the changes that no test catches.
// Takes minutes, so it is no part of `check`: `just mutation`, and every night in CI.
plugins {
    `java-library`
    id("info.solidsoft.pitest")
}

val libs = the<VersionCatalogsExtension>().named("libs")
fun version(alias: String) = libs.findVersion(alias).get().requiredVersion

pitest {
    pitestVersion = version("pitest")
    junit5PluginVersion = version("pitest-junit5")
    targetClasses = setOf("io.railyard.${project.name}.*")
    threads = (Runtime.getRuntime().availableProcessors() / 2).coerceIn(1, 8)
    mutationThreshold = 75
    outputFormats = setOf("HTML", "XML")
    timestampedReports = false
}
