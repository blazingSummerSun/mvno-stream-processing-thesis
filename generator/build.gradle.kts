plugins {
    id("mvno.java-application")
}

application {
    mainClass = "com.example.mvno.generator.GeneratorMain"
    // Generator only (pipelines use their own, identical flags): ZGC keeps GC pauses far below 1 ms. With G1,
    // young pauses of 10-100 ms stopped the sender thread and showed up as send lag (see DESIGN.md 4.10).
    applicationDefaultJvmArgs = listOf("-XX:+UseZGC", "-Xms2g", "-Xmx2g", "-XX:+AlwaysPreTouch")
}

dependencies {
    implementation(project(":common"))
    implementation(libs.kafka.clients)
    implementation(libs.jackson.dataformat.yaml)
    implementation(libs.hdrhistogram)
    implementation(libs.roaringbitmap)
    implementation(platform(libs.micrometer.bom))
    implementation(libs.bundles.metrics)
    implementation(libs.bundles.logging)

    testImplementation(platform(libs.testcontainers.bom))
    testImplementation(libs.testcontainers.kafka)
    testImplementation(libs.testcontainers.junit.jupiter)
}

// Scenario files live in the repository root; a test loads all of them to catch broken examples.
tasks.withType<Test>().configureEach {
    systemProperty("mvno.scenarios.dir", rootProject.file("scenarios").absolutePath)
    systemProperty("mvno.root.dir", rootProject.projectDir.absolutePath)
}

// `./gradlew :generator:run` resolves relative paths (scenario, output dir) against the repository root.
tasks.named<JavaExec>("run") {
    workingDir = rootProject.projectDir
}
