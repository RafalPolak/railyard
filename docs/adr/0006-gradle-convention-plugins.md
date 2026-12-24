# 0006. Gradle multi-project with convention plugins

**Status:** accepted, 2026-12-24

## Decision
Gradle 9.9 with the Kotlin DSL. Two convention plugins in `build-logic` (`railyard.java-conventions` and
`railyard.scala-conventions`) carry the toolchain, warnings-as-errors, formatting, tests and coverage gates. A module's
build file is one line plus its dependencies. Versions live in `gradle/libs.versions.toml`.

## Consequences
- A new module gets the 95 % gate by default; nobody has to remember it.
- The scoverage plugin has a Groovy-only `check { }` block. From Kotlin, add `CheckConfig` objects to `checks`.
- Locally Gradle runs in a container (no JDK on the host); CI uses the committed wrapper.
