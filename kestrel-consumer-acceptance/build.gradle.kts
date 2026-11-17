// The consumer acceptance of ADR-0014 (F): a separate project that depends only on the artifacts the
// release would publish, opens a cluster through the public API, runs an unmodified Apache Kafka
// client in another process and changes the cluster under it.
//
// It is run by the repository build (:kestrel-dist:acceptConsumer) after the artifacts are staged:
//   ./gradlew :kestrel-dist:acceptConsumer
// or by hand against an existing staging repository:
//   ./gradlew -p kestrel-consumer-acceptance test -Pkestrel.staging=build/staging-repo -Pkestrel.version=<version>
plugins {
    java
}

val kestrelVersion = providers.gradleProperty("kestrel.version").orNull
    ?: throw GradleException("kestrel.version is not set: give the version that was staged")
val staging = providers.gradleProperty("kestrel.staging").orNull
    ?: throw GradleException("kestrel.staging is not set: give the staging repository that verifyDistribution fills")

repositories {
    // KESTREL comes from the staging repository and from nowhere else; everything else from Central.
    maven {
        url = uri(file(staging))
        content { includeGroup("studio.goodlabs.kafka.kestrel") }
    }
    mavenCentral {
        content { excludeGroup("studio.goodlabs.kafka.kestrel") }
    }
}

// The platform classifier of the sidecar artifact, derived the way ADR-0008 (C) documents for a Gradle
// consumer: the build resolves it, before any test runs.
val platform: String = run {
    val os = System.getProperty("os.name").lowercase()
    val arch = System.getProperty("os.arch").lowercase()
    val system = when {
        os.contains("win") -> "windows"
        os.contains("mac") -> "darwin"
        os.contains("linux") -> "linux"
        else -> throw GradleException("no kestrel sidecar is packaged for operating system: $os")
    }
    val machine = when (arch) {
        "amd64", "x86_64" -> "amd64"
        "aarch64", "arm64" -> "arm64"
        else -> throw GradleException("no kestrel sidecar is packaged for architecture: $arch")
    }
    "$system-$machine"
}

dependencies {
    // What a consumer declares: the core, the backend, and the sidecar of their platform.
    implementation("studio.goodlabs.kafka.kestrel:kestrel-core:$kestrelVersion")
    implementation("studio.goodlabs.kafka.kestrel:kestrel-backend-kfake:$kestrelVersion")
    runtimeOnly("studio.goodlabs.kafka.kestrel:kestrel-backend-kfake-sidecar:$kestrelVersion:$platform")

    // The system under test: an ordinary Kafka client, unmodified.
    implementation("org.apache.kafka:kafka-clients:3.9.0")
    runtimeOnly("org.slf4j:slf4j-simple:2.0.16")

    testImplementation(platform("org.junit:junit-bom:5.11.3"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
    testImplementation("org.assertj:assertj-core:3.26.3")
}

tasks.withType<JavaCompile>().configureEach {
    options.release.set(17)
    options.compilerArgs.addAll(listOf("-Xlint:all", "-Werror"))
}

tasks.test {
    useJUnitPlatform()
    // The point of the acceptance: nothing here needs a Go toolchain. The tests, the client process and the
    // sidecar they launch run with every directory that holds `go` taken off the PATH, and a test checks it.
    val pathKey = System.getenv().keys.firstOrNull { it.equals("PATH", ignoreCase = true) } ?: "PATH"
    val withoutGo = (System.getenv(pathKey) ?: "")
        .split(File.pathSeparator)
        .filter { dir -> dir.isNotEmpty() && listOf("go", "go.exe").none { File(dir, it).isFile } }
        .joinToString(File.pathSeparator)
    environment(pathKey, withoutGo)
    testLogging {
        events("failed")
        exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
        showStandardStreams = false
    }
    // Opening a cluster launches a process and runs a client against it.
    systemProperty("kestrel.acceptance.version", kestrelVersion)
}
