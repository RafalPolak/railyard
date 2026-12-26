plugins { id("railyard.scala-conventions") }

dependencies {
    testImplementation(libs.scalacheck)
    testImplementation(libs.scalatestplus.scalacheck)
}
