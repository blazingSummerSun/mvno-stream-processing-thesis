// All business logic (model, codec, validation, enrichment, rating, aggregation) plus the small shared contracts
// between the processes (run files, metrics endpoint). No framework dependencies.
plugins {
    id("mvno.java-conventions")
    `java-library`
    `java-test-fixtures`
}

dependencies {
    api(platform(libs.jackson.bom))
    api(libs.jackson.databind)
    // Pipelines read the processing settings from the same scenario file as the generator (ProcessingConfig).
    implementation(libs.jackson.dataformat.yaml)

    // compileOnly: only thin adapters use these (Kafka serdes, metrics endpoint, run files). Every module that uses
    // an adapter already has the library (same catalog version); the domain code never needs it at runtime.
    compileOnly(libs.kafka.clients)
    compileOnly(libs.hdrhistogram)
    compileOnly(libs.roaringbitmap)
    compileOnly(platform(libs.micrometer.bom))
    compileOnly(libs.micrometer.registry.prometheus)
    testImplementation(libs.kafka.clients)
    testImplementation(libs.hdrhistogram)
    testImplementation(libs.roaringbitmap)

    testFixturesImplementation(libs.kafka.clients)
    testFixturesImplementation(libs.assertj.core)
    testFixturesImplementation(platform(libs.testcontainers.bom))
    testFixturesImplementation(libs.testcontainers.kafka)
}
