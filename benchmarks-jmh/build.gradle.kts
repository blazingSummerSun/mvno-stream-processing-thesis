// Microbenchmarks of the common processing steps only (not an architecture comparison).
plugins {
    id("mvno.java-conventions")
    alias(libs.plugins.jmh)
}

dependencies {
    jmh(project(":common"))
}

jmh {
    jmhVersion = libs.versions.jmh
}
