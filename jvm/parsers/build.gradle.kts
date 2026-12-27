plugins {
    id("railyard.java-conventions")
    id("railyard.mutation-conventions")
}

dependencies {
    api(project(":domain"))
    // Only in tests: two independent implementations of the same contract have to agree (ADR-0009).
    testImplementation(project(":simulator"))
}

// Small on purpose: StreamingTest reads more than this.
tasks.test { maxHeapSize = "256m" }

// Whole scenarios, and a file of 300 MB: once per build is fine, once per mutation would take hours.
pitest { excludedTestClasses = setOf("io.railyard.parsers.SimulatedFeedsTest") }
