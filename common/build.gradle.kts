// All business logic (model, codec, validation, enrichment, rating, aggregation). No framework dependencies.
plugins {
    id("mvno.java-conventions")
    `java-library`
}

dependencies {
    api(platform(libs.jackson.bom))
    api(libs.jackson.databind)
}
