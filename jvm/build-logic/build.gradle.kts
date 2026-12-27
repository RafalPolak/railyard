plugins { `kotlin-dsl` }

dependencies {
    implementation(libs.plugin.pitest)
    implementation(libs.plugin.scoverage)
    implementation(libs.plugin.spotless)
}
