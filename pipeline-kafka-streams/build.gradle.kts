plugins {
    id("mvno.java-application")
}

application {
    mainClass = "com.example.mvno.pipeline.kstreams.KafkaStreamsPipelineMain"
}

dependencies {
    implementation(project(":common"))
    implementation(libs.kafka.streams)
    implementation(platform(libs.micrometer.bom))
    implementation(libs.bundles.metrics)
    implementation(libs.bundles.logging)

    testImplementation(libs.kafka.streams.test.utils)
}
