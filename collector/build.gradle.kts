plugins {
    id("mvno.java-application")
}

application {
    mainClass = "com.example.mvno.collector.CollectorMain"
}

dependencies {
    implementation(project(":common"))
    implementation(libs.kafka.clients)
    implementation(libs.hdrhistogram)
    implementation(libs.roaringbitmap)
    implementation(platform(libs.micrometer.bom))
    implementation(libs.bundles.metrics)
    implementation(libs.bundles.logging)
}
