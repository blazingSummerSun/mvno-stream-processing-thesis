// Conventions shared by every Java module: Java 25 toolchain, compiler flags, JUnit 6.
plugins {
    java
}

val libs = the<VersionCatalogsExtension>().named("libs")

repositories {
    mavenCentral()
}

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(25)
    }
}

tasks.withType<JavaCompile>().configureEach {
    options.encoding = "UTF-8"
    options.release = 25
    options.compilerArgs.addAll(listOf("-Xlint:all", "-Xlint:-serial", "-Xlint:-processing"))
}

dependencies {
    testImplementation(platform(libs.findLibrary("junit-bom").get()))
    testImplementation(libs.findLibrary("junit-jupiter").get())
    testImplementation(libs.findLibrary("assertj-core").get())
    testRuntimeOnly(libs.findLibrary("junit-platform-launcher").get())
}

// Test tasks of different modules run one at a time, although the build is parallel: several tests check timing (the
// generator's send lag, end-to-end latency) against Kafka containers and must not compete with each other for CPU.
abstract class SerialTests : BuildService<BuildServiceParameters.None>

val serialTests = gradle.sharedServices.registerIfAbsent("serialTests", SerialTests::class) {
    maxParallelUsages = 1
}

tasks.withType<Test>().configureEach {
    useJUnitPlatform()
    usesService(serialTests)
}
