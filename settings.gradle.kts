plugins {
    id("org.gradle.toolchains.foojay-resolver-convention") version "1.0.0"
}

rootProject.name = "mvno"

include(
    "common",
    "generator",
    "collector",
    "pipeline-kafka-streams",
    "pipeline-pekko",
    "pipeline-vthreads",
    "pipeline-baseline",
    "benchmarks-jmh",
)
