// Modules that run inside Spark. Spark, Iceberg and their many dependencies come with the job image
// (docker/spark-base.Dockerfile), so they are never packaged, only compiled and tested against.
plugins { id("railyard.scala-conventions") }

val libs = the<VersionCatalogsExtension>().named("libs")
fun library(alias: String) = libs.findLibrary(alias).get()

dependencies {
    for (provided in listOf("spark-sql", "iceberg-spark", "spark-jackson-yaml")) {
        compileOnly(library(provided))
        testImplementation(library(provided))
    }
}

tasks.test {
    maxHeapSize = "2g"
    // Each JVM has its own Spark session and its own lake.
    maxParallelForks = (Runtime.getRuntime().availableProcessors() / 4).coerceIn(1, 4)
    systemProperty("user.timezone", "UTC")
    // What spark-submit adds by itself on Java 17 and later (JavaModuleOptions in Spark's launcher).
    jvmArgs(
        listOf(
            "java.lang", "java.lang.invoke", "java.lang.reflect", "java.io", "java.net", "java.nio",
            "java.util", "java.util.concurrent", "java.util.concurrent.atomic", "jdk.internal.ref",
            "sun.nio.ch", "sun.nio.cs", "sun.security.action", "sun.util.calendar",
        ).flatMap { listOf("--add-opens=java.base/$it=ALL-UNNAMED") } +
            listOf("-XX:+IgnoreUnrecognizedVMOptions", "-Djdk.reflect.useDirectMethodHandle=false"),
    )
}
