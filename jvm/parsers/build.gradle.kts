plugins { id("railyard.java-conventions") }

dependencies {
    api(project(":domain"))
    // Only in tests: two independent implementations of the same contract have to agree (ADR-0009).
    testImplementation(project(":simulator"))
}

// Small on purpose: StreamingTest reads more than this.
tasks.test { maxHeapSize = "256m" }
