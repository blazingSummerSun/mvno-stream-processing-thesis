plugins {
    id("mvno.java-application")
}

application {
    mainClass = "com.example.mvno.collector.CollectorMain"
    // The collector is a measuring instrument like the generator: ZGC keeps its own pauses out of the measured
    // latency. Containers take the flags from JAVA_OPTS (infra/.env); this is for `./gradlew :collector:run`.
    applicationDefaultJvmArgs = listOf("-XX:+UseZGC", "-Xms1g", "-Xmx1g", "-XX:+AlwaysPreTouch")
}

dependencies {
    implementation(project(":common"))
    implementation(libs.kafka.clients)
    implementation(libs.hdrhistogram)
    implementation(libs.roaringbitmap)
    implementation(platform(libs.micrometer.bom))
    implementation(libs.bundles.metrics)
    implementation(libs.bundles.logging)

    // End-to-end test: generator -> pipeline-baseline -> collector against a Kafka container.
    testImplementation(project(":generator"))
    testImplementation(project(":pipeline-baseline"))
    testImplementation(platform(libs.testcontainers.bom))
    testImplementation(libs.testcontainers.kafka)
    testImplementation(libs.testcontainers.junit.jupiter)
}

tasks.withType<Test>().configureEach {
    systemProperty("mvno.scenarios.dir", rootProject.file("scenarios").absolutePath)
}
