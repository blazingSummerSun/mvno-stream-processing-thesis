// Microbenchmarks of the common processing steps only (not an architecture comparison).
// Defaults are a short smoke run; for real numbers override, e.g.
//   ./gradlew :benchmarks-jmh:jmh -Pjmh.warmupIterations=5 -Pjmh.iterations=10 -Pjmh.fork=3 -Pjmh.time=5s
plugins {
    id("mvno.java-conventions")
    alias(libs.plugins.jmh)
}

dependencies {
    jmh(project(":common"))
}

fun intProperty(name: String, default: Int) = providers.gradleProperty(name).map { it.toInt() }.orElse(default)

jmh {
    jmhVersion = libs.versions.jmh
    warmupIterations = intProperty("jmh.warmupIterations", 2)
    iterations = intProperty("jmh.iterations", 3)
    fork = intProperty("jmh.fork", 1)
    warmup = providers.gradleProperty("jmh.time").orElse("1s")
    timeOnIteration = providers.gradleProperty("jmh.time").orElse("1s")
    resultFormat = "JSON"
}
