plugins {
    id("mvno.java-application")
}

application {
    mainClass = "com.example.mvno.baseline.BaselineMain"
    // The JVM flags shared by all pipeline variants (DESIGN.md 6). Containers take them from PIPELINE_JAVA_OPTS in
    // infra/.env; this copy is for `./gradlew :pipeline-baseline:run`.
    applicationDefaultJvmArgs = listOf("-XX:+UseG1GC", "-Xms1g", "-Xmx1g", "-XX:+AlwaysPreTouch")
}

dependencies {
    implementation(project(":common"))
    implementation(libs.kafka.clients)
    implementation(platform(libs.micrometer.bom))
    implementation(libs.bundles.metrics)
    implementation(libs.bundles.logging)
}
