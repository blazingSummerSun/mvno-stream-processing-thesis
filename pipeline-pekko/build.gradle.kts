plugins {
    id("mvno.java-application")
}

application {
    mainClass = "com.example.mvno.pipeline.pekko.PekkoPipelineMain"
}

dependencies {
    implementation(project(":common"))
    implementation(libs.pekko.stream)
    implementation(libs.pekko.slf4j)
    implementation(libs.pekko.connectors.kafka)
    implementation(platform(libs.micrometer.bom))
    implementation(libs.bundles.metrics)
    implementation(libs.bundles.logging)
}
