// All business logic (model, codec, validation, enrichment, rating, aggregation). No framework dependencies.
plugins {
    id("mvno.java-conventions")
    `java-library`
}

dependencies {
    api(platform(libs.jackson.bom))
    api(libs.jackson.databind)

    // Only the thin adapters in com.example.mvno.common.kafka use it. Every module that uses those adapters
    // already has kafka-clients (same catalog version); the domain code never needs it at runtime.
    compileOnly(libs.kafka.clients)
    testImplementation(libs.kafka.clients)
}
