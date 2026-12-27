plugins {
    id("mvno.java-application")
}

application {
    mainClass = "com.example.mvno.pipeline.vthreads.VirtualThreadsPipelineMain"
    // Structured concurrency is a preview API in JDK 25 (JEP 505). Preview is enabled in this module only.
    applicationDefaultJvmArgs = listOf("-XX:+UseG1GC", "-Xms1g", "-Xmx1g", "-XX:+AlwaysPreTouch", "--enable-preview")
}

tasks.withType<JavaCompile>().configureEach {
    options.compilerArgs.addAll(listOf("--enable-preview", "-Xlint:-preview"))
}

tasks.withType<Test>().configureEach {
    jvmArgs("--enable-preview")
}

dependencies {
    implementation(project(":common"))
    implementation(libs.kafka.clients)
    implementation(platform(libs.micrometer.bom))
    implementation(libs.bundles.metrics)
    implementation(libs.bundles.logging)
    testImplementation(testFixtures(project(":common")))
}
