// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// The production kfake backend, tested as a consumer would meet it: the Go sidecar is built and
// launched as a process, reached through the gRPC adapter, and held to the backend contract suite
// and to what an unmodified Kafka client sees. Needs Go on the PATH (the build says so if not).
dependencies {
    testImplementation(project(":kestrel-adapters:grpc"))
    testImplementation(project(":kestrel-bootstrap"))
    testImplementation(project(":kestrel-adapters:kafka-actors"))
    testImplementation(project(":kestrel-tests:backend-contract"))
    // The comparison model and the real-Kafka reference fixture (#26); the differential test is opt-in, see realKafkaConformance.
    testImplementation(project(":kestrel-tests:simulator-conformance"))
    testImplementation(project(":kestrel-backends:inmemory-stub"))
    // The real Kafka backend (#299, ADR-0021) and its managed provisioner: tests of them and the differential comparison
    // of the sidecar with real Kafka through it. All of it that needs Docker is tagged real-kafka, like the differential.
    testImplementation(project(":kestrel-backends:kafka-real"))
    testImplementation(project(":kestrel-backends:kafka-real-managed"))
    // The cross-client runs (CrossClientScenarioTest) start the remote host over the real sidecar, as the Go suite does.
    testImplementation(project(":kestrel-host"))
    testImplementation(libs.grpc.api)
    testImplementation(libs.grpc.stub)
    testImplementation(libs.grpc.protobuf)
    testImplementation(libs.protobuf.java)
    testImplementation(libs.grpc.netty.shaded)
    testImplementation(libs.kafka.clients)
    testRuntimeOnly(libs.slf4j.simple)
}

val buildSidecar = project(":kestrel-backends:kfake").tasks.named("buildSidecar")

// Chosen from measurement, not from the core count (i9-14900HX, 32 threads; test task wall time with 1/2/4/8 forks:
// 475/261/154/104 s). Each fork is a JVM plus Go sidecars and real Kafka clients, so several agents building at once are bounded by
// memory before CPU: 4 takes most of the gain without the footprint of 8.
val DEFAULT_TEST_FORKS = 4
val DEFAULT_QUALIFICATION_PARALLELISM = 2

tasks.test {
    // The Docker-network witness needs a Docker daemon, so it is opt-in (see dockerWitness below).
    useJUnitPlatform { excludeTags("docker", "real-kafka", "real-kafka-actor-qualification") }
    dependsOn(buildSidecar)
    // Resolved when the task runs, so configuring the build never needs Go.
    jvmArgumentProviders.add(
        CommandLineArgumentProvider {
            listOf("-Dkestrel.sidecar=" + buildSidecar.get().outputs.files.singleFile.absolutePath)
        },
    )
    // How many plans of an exhaustive qualification run at once inside one fork (KafkaActorExecutorTest, ManagedHostWorkflowTest).
    // Each plan has its own backend session and clients, so this changes wall-clock and never what is judged; 1 is the serial
    // diagnostic mode. The default is what the two-vCPU CI runner holds; it multiplies with -Pkestrel.test.forks. Neither this nor
    // the timings directory is an input of the result: the same plans pass or fail at any width.
    val qualificationParallelism = providers.gradleProperty("kestrel.qualification.parallelism").map {
        requireNotNull(it.toIntOrNull()?.takeIf { n -> n >= 1 }) { "-Pkestrel.qualification.parallelism must be a whole number of at least 1, not '$it'" }
    }.getOrElse(DEFAULT_QUALIFICATION_PARALLELISM)
    val timingsDir = layout.buildDirectory.dir("qualification-timings")
    jvmArgumentProviders.add(
        CommandLineArgumentProvider {
            listOf(
                "-Dkestrel.qualification.parallelism=$qualificationParallelism",
                "-Djunit.jupiter.execution.parallel.config.fixed.parallelism=$qualificationParallelism",
                "-Dkestrel.timings.dir=" + timingsDir.get().asFile.absolutePath,
            )
        },
    )
    // The sidecar is an external process whose source Gradle cannot see through the Java inputs. Both inputs are keyed by content,
    // never by where the checkout is, so a result recorded in another worktree with the same sidecar and scenario can be reused.
    inputs.files(buildSidecar.get().outputs.files).withPathSensitivity(PathSensitivity.NONE).withPropertyName("sidecar")
    // The scenario both clients run (CrossClientScenarioTest here, crossclient_test.go in the Go suite).
    inputs.file(rootProject.file("kestrel-tests/remote-go/contracts/cross-client.textproto")).withPathSensitivity(PathSensitivity.NONE).withPropertyName("crossClientScenario")
    inputs.file(rootProject.file("kestrel-tests/remote-go/contracts/portable-record-recovery.textproto")).withPathSensitivity(PathSensitivity.NONE).withPropertyName("portableRecordRecoveryScenario")
    // Test classes run in parallel JVM forks (#303): the backend contract suite is split into partition classes
    // (KfakeContractPartitions), each starting a sidecar of its own on 127.0.0.1:0, so nothing is shared between forks. A fork's
    // sidecars end with it (--exit-on-stdin-eof), however it ended. -Pkestrel.test.forks=1 runs everything in one JVM, as before.
    maxParallelForks = providers.gradleProperty("kestrel.test.forks").map {
        requireNotNull(it.toIntOrNull()?.takeIf { n -> n >= 1 }) { "-Pkestrel.test.forks must be a whole number of at least 1, not '$it'" }
    }.getOrElse(DEFAULT_TEST_FORKS)
}

// The Docker-network reachability witness (#55) needs a Docker daemon, so it is not part of `test` or `build`:
// `./gradlew :kestrel-tests:kfake-backend:dockerWitness` runs it, and it fails, never skips, when asked for
// without Docker.
val kfakeGo = project(":kestrel-backends:kfake")
val dockerProbeDir = layout.buildDirectory.dir("docker-probe")
val containerArch = when (System.getProperty("os.arch").lowercase()) {
    "aarch64", "arm64" -> "arm64"
    else -> "amd64"
}

// The franz-go client the container runs: the adapter/cluster test binary for Linux, static.
val buildFranzGoProbe by tasks.registering(Exec::class) {
    description = "Cross-compiles the franz-go container probe (the adapter/cluster test binary) for Linux."
    dependsOn(kfakeGo.tasks.named("generateGoWire"))
    workingDir = kfakeGo.layout.projectDirectory.asFile
    inputs.files(kfakeGo.fileTree(kfakeGo.layout.projectDirectory) { include("**/*.go", "go.mod", "go.sum"); exclude("build/**") })
    outputs.file(dockerProbeDir.map { it.file("cluster.test") })
    environment("GOOS", "linux")
    environment("GOARCH", containerArch)
    environment("CGO_ENABLED", "0")
    doFirst {
        commandLine(
            "go", "test", "-c", "-o", dockerProbeDir.get().file("cluster.test").asFile.absolutePath,
            "./adapter/cluster",
        )
    }
}

// The Kafka client libraries the container's JRE runs the Java probe with.
val stageJavaProbeLibs by tasks.registering(Sync::class) {
    from(configurations.named("testRuntimeClasspath").map { classpath ->
        classpath.filter { jar -> listOf("kafka-clients", "slf4j", "lz4", "snappy", "zstd").any { jar.name.contains(it) } }
    })
    into(dockerProbeDir.map { it.dir("libs") })
}

val dockerWitness by tasks.registering(Test::class) {
    description = "Runs the Docker-network reachability witness (needs a Docker daemon; fails without one)."
    group = "verification"
    testClassesDirs = sourceSets["test"].output.classesDirs
    classpath = sourceSets["test"].runtimeClasspath
    useJUnitPlatform { includeTags("docker") }
    dependsOn(buildSidecar, buildFranzGoProbe, stageJavaProbeLibs)
    inputs.files(buildSidecar.get().outputs.files)
    jvmArgumentProviders.add(
        CommandLineArgumentProvider {
            listOf(
                "-Dkestrel.sidecar=" + buildSidecar.get().outputs.files.singleFile.absolutePath,
                "-Dkestrel.docker.probe.go=" + dockerProbeDir.get().file("cluster.test").asFile.absolutePath,
                "-Dkestrel.docker.probe.libs=" + dockerProbeDir.get().dir("libs").asFile.absolutePath,
                "-Dkestrel.docker.probe.source=" + layout.projectDirectory
                    .file("src/test/java/studio/goodlabs/kafka/kestrel/tests/kfake/DockerProbe.java").asFile.absolutePath,
            )
        },
    )
    // never up to date: whether Docker answers is not an input Gradle can see
    outputs.upToDateWhen { false }
    testLogging { events("passed", "failed") }
}

// The differential comparison against real Apache Kafka (#26, ADR-0009) needs a Docker daemon, so it is not part of
// `test` or `build`: `./gradlew :kestrel-tests:kfake-backend:realKafkaConformance` runs it, it fails, never skips,
// without Docker, and it writes its structured result to build/conformance whether it passes or not.
val realKafkaConformance by tasks.registering(Test::class) {
    description = "Runs the kfake-versus-real-Kafka differential comparison (needs a Docker daemon; fails without one)."
    group = "verification"
    testClassesDirs = sourceSets["test"].output.classesDirs
    classpath = sourceSets["test"].runtimeClasspath
    useJUnitPlatform { includeTags("real-kafka") }
    dependsOn(buildSidecar)
    inputs.files(buildSidecar.get().outputs.files)
    jvmArgumentProviders.add(
        CommandLineArgumentProvider {
            listOf(
                "-Dkestrel.sidecar=" + buildSidecar.get().outputs.files.singleFile.absolutePath,
                "-Dkestrel.version=" + project.version,
            )
        },
    )
    // never up to date: whether Docker answers, and what real Kafka does, are not inputs Gradle can see
    outputs.upToDateWhen { false }
    testLogging { events("passed", "failed") }
}

val realKafkaActorQualification by tasks.registering(Test::class) {
    description = "Qualifies the actor plans named by -PrealKafkaPlans on real Kafka (needs Docker; fails without plans, without Docker, or when a plan cannot run)."
    group = "verification"
    testClassesDirs = sourceSets["test"].output.classesDirs
    classpath = sourceSets["test"].runtimeClasspath
    useJUnitPlatform { includeTags("real-kafka-actor-qualification") }
    doFirst { require(providers.gradleProperty("realKafkaPlans").isPresent) { "name the plans to qualify: -PrealKafkaPlans=<plan-id>[,<plan-id>...]" } }
    dependsOn(buildSidecar)
    inputs.files(buildSidecar.get().outputs.files)
    jvmArgumentProviders.add(
        CommandLineArgumentProvider {
            listOf(
                "-Dkestrel.sidecar=" + buildSidecar.get().outputs.files.singleFile.absolutePath,
                "-Dkestrel.version=" + project.version,
            ) + listOfNotNull(
                // Plans for RealKafkaActorExecutorTest to run, comma separated: -PrealKafkaPlans=transaction.native-produce-identity
                providers.gradleProperty("realKafkaPlans").orNull?.let { "-Dkestrel.realKafkaPlans=$it" },
            )
        },
    )
    // never up to date: whether Docker answers, and what real Kafka does, are not inputs Gradle can see
    outputs.upToDateWhen { false }
    testLogging { events("passed", "failed") }
}
