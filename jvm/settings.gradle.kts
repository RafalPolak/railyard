pluginManagement { includeBuild("build-logic") }

dependencyResolutionManagement {
    repositoriesMode = RepositoriesMode.FAIL_ON_PROJECT_REPOS
    repositories { mavenCentral() }
}

rootProject.name = "railyard"

include("contracts", "domain", "ingest-cli", "parsers", "planner", "simulator", "spark-common", "spark-jobs")
