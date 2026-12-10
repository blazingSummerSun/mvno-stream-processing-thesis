plugins {
    id("mvno.java-application")
}

application {
    mainClass = "com.example.mvno.generator.GeneratorMain"
}

dependencies {
    implementation(project(":common"))
    implementation(libs.kafka.clients)
    implementation(libs.jackson.dataformat.yaml)
    implementation(platform(libs.micrometer.bom))
    implementation(libs.bundles.metrics)
    implementation(libs.bundles.logging)
}
