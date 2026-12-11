// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// The consumer acceptance of ADR-0014 (F): a separate project that depends only on the artifacts the
// release would publish, opens a cluster through the public API, runs an unmodified Apache Kafka
// client in another process and changes the cluster under it.
//
// It is run by the repository build (:kestrel-dist:acceptConsumer) after the artifacts are staged:
//   ./gradlew :kestrel-dist:acceptConsumer
// or by hand against an existing staging repository:
//   ./gradlew -p kestrel-consumer-acceptance test -Pkestrel.staging=build/staging-repo -Pkestrel.version=<version>
// --8<-- [start:consumer-build]
plugins {
    java
}

val kestrelVersion = providers.gradleProperty("kestrel.version").orNull
    ?: throw GradleException("kestrel.version is not set: give the version that was staged")
val staging = providers.gradleProperty("kestrel.staging").orNull
    ?: throw GradleException("kestrel.staging is not set: give the staging repository that verifyDistribution fills")
// The Kafka client the consumer tests with. 3.9.2 unless acceptConsumer passes the line the main build runs against
// (-Pkestrel.kafkaClients there), so the packaged artifacts are accepted with a 4.x client as well as a 3.x one.
val kafkaClients = providers.gradleProperty("kestrel.kafkaClients").getOrElse("3.9.2")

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
    // What a consumer declares: the core, the backend, and the sidecar of their platform; and, to run a scenario
    // from a test, the optional JUnit adapter.
    implementation("studio.goodlabs.kafka.kestrel:kestrel-core:$kestrelVersion")
    testImplementation("studio.goodlabs.kafka.kestrel:kestrel-junit5:$kestrelVersion")
    implementation("studio.goodlabs.kafka.kestrel:kestrel-backend-kfake:$kestrelVersion")
    // To run a catalogue scenario without writing its workload, the optional managed executor; the Kafka client below is its runtime.
    implementation("studio.goodlabs.kafka.kestrel:kestrel-kafka-actors:$kestrelVersion")
    runtimeOnly("studio.goodlabs.kafka.kestrel:kestrel-backend-kfake-sidecar:$kestrelVersion:$platform")

    // The example application uses an ordinary Kafka client, unmodified.
    implementation("org.apache.kafka:kafka-clients:$kafkaClients")
    runtimeOnly("org.slf4j:slf4j-simple:2.0.20")

    testImplementation(platform("org.junit:junit-bom:5.11.3"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
    testImplementation("org.assertj:assertj-core:3.27.7")
}
// --8<-- [end:consumer-build]

// --8<-- [start:consumer-tasks]
tasks.withType<JavaCompile>().configureEach {
    options.release.set(17)
    options.compilerArgs.addAll(listOf("-Xlint:all", "-Werror"))
}

tasks.withType<Test>().configureEach {
    // The exhaustive packaged qualification inventory (#344) is run once, from the pin (:kestrel-dist:acceptPinnedConsumption passes
    // -Pkestrel.qualification.packaged=true); the plain run keeps the representative smoke tests and does not run it a second time.
    val packagedQualification = providers.gradleProperty("kestrel.qualification.packaged").map { it != "false" }.getOrElse(false)
    useJUnitPlatform { if (!packagedQualification) excludeTags("packaged-qualification") }
}
// --8<-- [end:consumer-tasks]

tasks.test {
    // The point of the acceptance: nothing here needs a Go toolchain. The tests, the client process and the
    // sidecar they launch run with every directory that holds `go` taken off the PATH, and a test checks it.
    val pathKey = System.getenv().keys.firstOrNull { it.equals("PATH", ignoreCase = true) } ?: "PATH"
    val withoutGo = (System.getenv(pathKey) ?: "")
        .split(File.pathSeparator)
        .filter { dir -> dir.isNotEmpty() && listOf("go", "go.exe").none { File(dir, it).isFile } }
        .joinToString(File.pathSeparator)
    environment(pathKey, withoutGo)
    // The pin script and tar are consumer-side tooling, not the thing that must work without Go, and on some hosts
    // /usr/bin holds a `go` and so is taken off the PATH above. Hand them the PATH the build itself had.
    systemProperty("kestrel.pin.hostPath", System.getenv(pathKey) ?: "")
    testLogging {
        events("failed")
        exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
        showStandardStreams = false
    }
    // The qualification report of the packaged inventory, generated evidence for the gate (#344); removed first so a stale one is never read.
    val qualificationReport = layout.buildDirectory.file("qualification/pinned.tsv").get().asFile
    systemProperty("kestrel.qualification.report", qualificationReport.absolutePath)
    doFirst { qualificationReport.delete() }
    // Opening a cluster launches a process and runs a client against it.
    systemProperty("kestrel.acceptance.version", kestrelVersion)

    // Pinned consumption (#122): when the caller obtained KESTREL by version and SHA-256 with pin/kestrel-pin.sh,
    // it hands the pin over, and `staging` is the repository the script verified and unpacked.
    for (key in listOf("bash", "script", "archive", "sha256", "version", "verified")) {
        providers.gradleProperty("kestrel.pin.$key").orNull?.let { systemProperty("kestrel.pin.$key", it) }
    }
    if (providers.gradleProperty("kestrel.pin.archive").isPresent) {
        systemProperty("kestrel.pin.platform", platform)
        systemProperty("kestrel.pin.repo", staging)
    }

    // The launcher keeps the extracted sidecar in a cache under the temporary directory. This run gets a
    // temporary directory of its own, emptied first, so the sidecar can only come from the staged artifact and
    // never from an earlier run, and so what is left behind afterwards is exactly this run's.
    val temporary = layout.buildDirectory.dir("acceptance-tmp").get().asFile
    systemProperty("java.io.tmpdir", temporary.absolutePath)
    doFirst {
        temporary.deleteRecursively()
        temporary.mkdirs()
    }
    doLast {
        // The cache was filled from the artifact (the default location, which no test configured)...
        val extracted = temporary.walkTopDown().filter { it.isFile && it.name.startsWith("kestrel-kfake") }.toList()
        if (extracted.isEmpty()) {
            throw GradleException("no sidecar was extracted into the temporary directory of this run: the default cache was not used")
        }
        // ...and no sidecar that was started from it is still running.
        val under = temporary.absolutePath
        val alive = ProcessHandle.allProcesses()
            .filter { it.isAlive && it.info().command().map { c -> c.startsWith(under) }.orElse(false) }
            .map { "${it.pid()} ${it.info().command().orElse("?")}" }
            .toList()
        if (alive.isNotEmpty()) {
            throw GradleException("the run left a sidecar process behind: $alive")
        }
        // The cache is kept on purpose (it is what makes the next launch cheap and is verified before every use);
        // nothing else of ours may be left in the temporary directory.
        val leftovers = (temporary.listFiles() ?: emptyArray()).map { it.name }
            .filter { (it.startsWith("kestrel") || it.startsWith("junit")) && !it.startsWith("kestrel-sidecar-cache-") }
        if (leftovers.isNotEmpty()) {
            throw GradleException("the run left files behind in its temporary directory: $leftovers")
        }
    }
}
