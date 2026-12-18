// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// The Go consumer of the remote API (ADR-0017 section 4, B1): committed generated stubs of kestrel.remote.v1 (`remotev1/`) and
// the Go suite of the shared consumer contract (`conformance/`), which uses only those generated bindings and plain Go
// libraries, never a KESTREL helper. Gradle does what needs the pins the Java build already has, so a clean checkout
// needs nothing installed beyond Go and a JRE:
//
//  * generateRemoteBindings: compile kestrel-protocol's remote.proto for Go with the pinned protoc and protoc-gen-go and
//    protoc-gen-go-grpc built from the versions in go.mod. Unlike the sidecar's internal/wire, THESE ARE CHECKED IN
//    (ADR-0017 section 4): a Go consumer builds with `go build` and no Gradle.
//  * checkRemoteBindings: regenerate into the build directory and fail if the committed stubs differ (they must be current).
//  * goTest: run the Go suite against a real host (a child JVM) over the real kfake sidecar. Part of `check`.
//
// The pinned-artifacts run of the same suite is :kestrel-dist:acceptPinnedRemote.
import java.io.FileOutputStream

plugins {
    base
}

val protoc: Configuration by configurations.creating
val protoIncludes: Configuration by configurations.creating
val hostClasspath: Configuration by configurations.creating {
    isCanBeConsumed = false
    isCanBeResolved = true
    attributes { attribute(Usage.USAGE_ATTRIBUTE, objects.named(Usage::class.java, Usage.JAVA_RUNTIME)) }
}

// The host a Go harness reaches the real Kafka backend through (ADR-0021): the ordinary host plus the backend and its managed
// provisioner, which needs a Docker daemon. Separate from hostClasspath so the ordinary suite never carries them.
val realKafkaHostClasspath: Configuration by configurations.creating {
    isCanBeConsumed = false
    isCanBeResolved = true
    extendsFrom(hostClasspath)
    attributes { attribute(Usage.USAGE_ATTRIBUTE, objects.named(Usage::class.java, Usage.JAVA_RUNTIME)) }
}

// The host a Go harness reaches managed execution through: the ordinary host plus the optional Kafka client adapter, installed
// only by an explicit --managed-executor argument. Separate from hostClasspath so the ordinary suite never carries a Kafka client.
val managedHostClasspath: Configuration by configurations.creating {
    isCanBeConsumed = false
    isCanBeResolved = true
    extendsFrom(hostClasspath)
    attributes { attribute(Usage.USAGE_ATTRIBUTE, objects.named(Usage::class.java, Usage.JAVA_RUNTIME)) }
}

val nativeClassifier: String = run {
    val os = System.getProperty("os.name").lowercase()
    val arch = System.getProperty("os.arch").lowercase()
    val osName = when {
        os.contains("win") -> "windows"
        os.contains("mac") -> "osx"
        os.contains("linux") -> "linux"
        else -> throw GradleException("no protoc binary is known for operating system: $os")
    }
    val archName = when (arch) {
        "amd64", "x86_64" -> "x86_64"
        "aarch64", "arm64" -> "aarch_64"
        else -> throw GradleException("no protoc binary is known for architecture: $arch")
    }
    "$osName-$archName"
}

dependencies {
    protoc(libs.protobuf.protoc.get().toString() + ":" + nativeClassifier + "@exe")
    protoIncludes(libs.protobuf.java)
    hostClasspath(project(":kestrel-host"))
    // The kfake BackendProvider the host discovers.
    hostClasspath(project(":kestrel-adapters:grpc"))
    // The real Kafka backend and its managed provisioner, for the opt-in goTestRealKafka only.
    realKafkaHostClasspath(project(":kestrel-backends:kafka-real-managed"))
    // The optional Kafka client adapter, for the opt-in goTestManaged only.
    managedHostClasspath(project(":kestrel-adapters:kafka-actors"))
}

val goDir = layout.projectDirectory
val protoDir = rootProject.layout.projectDirectory.dir("kestrel-protocol/src/main/proto")
val bindingsDir = goDir.dir("remotev1")
val toolsDir = layout.buildDirectory.dir("gotools")
val exe = if (System.getProperty("os.name").lowercase().contains("win")) ".exe" else ""
val modulePath = "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go"

// What a Go task's result depends on besides its sources: the version, the target and every setting that changes what `go` builds or
// vets or tests (the architecture level, the C compiler and its flags, a workspace file). It is a value of the environment of the
// build, so a change of any of them is a different input.
val toolchain = providers.exec {
    commandLine(
        "go", "env", "GOVERSION", "GOOS", "GOARCH", "CGO_ENABLED", "GOFLAGS", "GOEXPERIMENT", "GOTOOLCHAIN",
        "GOAMD64", "GOARM", "GOARM64", "GO386", "GOWORK", "CC", "CXX", "CGO_CFLAGS", "CGO_CXXFLAGS", "CGO_LDFLAGS",
    )
}.standardOutput.asText

val goTools by tasks.registering(Exec::class) {
    description = "Builds protoc-gen-go and protoc-gen-go-grpc at the versions pinned in go.mod."
    workingDir = goDir.asFile
    inputs.files(goDir.file("go.mod"), goDir.file("go.sum")).withPathSensitivity(PathSensitivity.RELATIVE).withPropertyName("pins")
    // The generators are built with this toolchain: a different Go builds different executables from the same pins.
    inputs.property("toolchain", toolchain)
    outputs.dir(toolsDir)
    doFirst { toolsDir.get().asFile.mkdirs() }
    commandLine(
        "go", "build", "-o", toolsDir.get().asFile.absolutePath + File.separator,
        "google.golang.org/protobuf/cmd/protoc-gen-go",
        "google.golang.org/grpc/cmd/protoc-gen-go-grpc",
    )
}

val unpackProtoIncludes by tasks.registering(Copy::class) {
    from(provider { protoIncludes.files.map { zipTree(it) } }) { include("google/protobuf/*.proto") }
    into(layout.buildDirectory.dir("protoc-include"))
}

fun protocCommand(out: File): List<String> {
    val protocExe = protoc.singleFile
    protocExe.setExecutable(true)
    return listOf(
        protocExe.absolutePath,
        "-I", protoDir.asFile.absolutePath,
        "-I", layout.buildDirectory.dir("protoc-include").get().asFile.absolutePath,
        "--plugin=protoc-gen-go=" + toolsDir.get().asFile.absolutePath + File.separator + "protoc-gen-go" + exe,
        "--plugin=protoc-gen-go-grpc=" + toolsDir.get().asFile.absolutePath + File.separator + "protoc-gen-go-grpc" + exe,
        "--go_out=" + out.absolutePath, "--go_opt=module=$modulePath",
        "--go-grpc_out=" + out.absolutePath, "--go-grpc_opt=module=$modulePath",
        protoDir.file("kestrel/remote/v1/remote.proto").asFile.absolutePath,
    )
}

val generateRemoteBindings by tasks.registering(Exec::class) {
    description = "Regenerates the committed Go stubs of the remote API into remotev1/ (run it after a schema change and commit the result)."
    group = "build"
    dependsOn(goTools, unpackProtoIncludes)
    workingDir = goDir.asFile
    inputs.dir(protoDir.dir("kestrel/remote"))
    inputs.files(protoc)
    // Only generated sources are outputs; module metadata is not generated.
    inputs.dir(toolsDir)
    inputs.dir(layout.buildDirectory.dir("protoc-include"))
    inputs.files(goDir.file("go.mod"), goDir.file("go.sum"))
    inputs.property("toolchain", toolchain)
    outputs.files(bindingsDir.file("remote.pb.go"), bindingsDir.file("remote_grpc.pb.go"))
    doFirst {
        // The directory is also a Go module (go.mod, go.sum, README.md): only the generated sources are replaced.
        listOf("remote.pb.go", "remote_grpc.pb.go").forEach { bindingsDir.file(it).asFile.delete() }
        commandLine(protocCommand(goDir.asFile))
    }
}

// What a Go task of this module is declared to depend on (see kestrel-backends/kfake/build.gradle.kts for the reasoning): the
// sources and every other file of the module (a verification task may read any), the Go toolchain and target, and, for the suite,
// the host and the sidecar it runs against. -Pkestrel.verify.fresh is the mandatory fresh verification: nothing recorded is reused.
val verifyFresh = providers.gradleProperty("kestrel.verify.fresh").map { it != "false" }.orElse(false)
val goSources = fileTree(goDir) { exclude("build/**") }

fun Exec.recordsSuccessIn(marker: Provider<RegularFile>) {
    outputs.file(marker)
    doFirst { marker.get().asFile.delete() }
    doLast { marker.get().asFile.apply { parentFile.mkdirs(); writeText("ok\n") } }
}

val checkRemoteBindings by tasks.registering {
    description = "Fails if the committed Go stubs are not what the schema generates."
    group = "verification"
    dependsOn(goTools, unpackProtoIncludes)
    mustRunAfter(generateRemoteBindings)
    inputs.dir(protoDir.dir("kestrel/remote")).withPathSensitivity(PathSensitivity.RELATIVE).withPropertyName("schema")
    inputs.dir(bindingsDir).withPathSensitivity(PathSensitivity.RELATIVE).withPropertyName("committedBindings")
    inputs.files(protoc).withPathSensitivity(PathSensitivity.NONE).withPropertyName("protoc")
    // What generates the stubs it compares with, by content: the generator executables goTools built and the imported schema files
    // unpackProtoIncludes copied (dependsOn orders the tasks; it does not make their outputs inputs), the pins and the toolchain.
    inputs.dir(toolsDir).withPathSensitivity(PathSensitivity.NONE).withPropertyName("generators")
    inputs.dir(layout.buildDirectory.dir("protoc-include")).withPathSensitivity(PathSensitivity.RELATIVE).withPropertyName("protoIncludes")
    inputs.files(goDir.file("go.mod"), goDir.file("go.sum")).withPathSensitivity(PathSensitivity.RELATIVE).withPropertyName("generatorPins")
    inputs.property("toolchain", toolchain)
    val marker = layout.buildDirectory.file("verification/checkRemoteBindings.ok")
    outputs.file(marker)
    outputs.upToDateWhen { !verifyFresh.get() }
    // A pure function of the inputs above: another checkout with the same ones need not run protoc again.
    outputs.cacheIf { !verifyFresh.get() }
    doFirst { marker.get().asFile.delete() }
    doLast {
        val scratch = layout.buildDirectory.dir("_generated-remotev1").get().asFile
        scratch.deleteRecursively()
        scratch.mkdirs()
        val process = ProcessBuilder(protocCommand(scratch)).directory(goDir.asFile).redirectErrorStream(true).start()
        val output = process.inputStream.readBytes().toString(Charsets.UTF_8)
        if (process.waitFor() != 0) throw GradleException("protoc failed:\n$output")
        val fresh = File(scratch, "remotev1")
        val problems = mutableListOf<String>()
        for (f in fresh.listFiles().orEmpty().sortedBy { it.name }) {
            val committed = File(bindingsDir.asFile, f.name)
            if (!committed.isFile) {
                problems += "${f.name} is not committed"
            } else if (!committed.readBytes().contentEquals(f.readBytes())) {
                problems += "${f.name} is not what remote.proto generates"
            }
        }
        for (f in bindingsDir.asFile.listFiles().orEmpty().filter { it.name.endsWith(".go") }) {
            if (!File(fresh, f.name).isFile) problems += "${f.name} is committed but not generated"
        }
        if (problems.isNotEmpty()) {
            throw GradleException(
                "the committed Go bindings are stale:\n  - " + problems.joinToString("\n  - ") +
                    "\nrun ./gradlew :kestrel-tests:remote-go:generateRemoteBindings and commit the result",
            )
        }
        marker.get().asFile.apply { parentFile.mkdirs(); writeText("ok\n") }
    }
}

val buildSidecar = project(":kestrel-backends:kfake").tasks.named("buildSidecar")

val goVet by tasks.registering(Exec::class) {
    group = "verification"
    workingDir = goDir.asFile
    mustRunAfter(generateRemoteBindings)
    inputs.files(goSources).withPathSensitivity(PathSensitivity.RELATIVE).withPropertyName("sources")
    inputs.property("toolchain", toolchain)
    outputs.upToDateWhen { !verifyFresh.get() }
    recordsSuccessIn(layout.buildDirectory.file("verification/goVet.ok"))
    commandLine("go", "vet", "./...")
}

// The reusable binding session module is a Go module of its own (like remotev1), so `./...` of the suite does not reach it: its tests, which hold the
// session's own discipline (journal before acknowledgement, no repeated effect, cleanup once, reconnection), run here without a host.
val goTestBindingSession by tasks.registering(Exec::class) {
    description = "Runs the tests of the binding session module (its journal, acknowledgement, reconnection and cleanup discipline) without a host."
    group = "verification"
    workingDir = goDir.dir("bindingsession").asFile
    mustRunAfter(generateRemoteBindings)
    inputs.files(goSources).withPathSensitivity(PathSensitivity.RELATIVE).withPropertyName("sources")
    inputs.property("toolchain", toolchain)
    outputs.upToDateWhen { !verifyFresh.get() }
    recordsSuccessIn(layout.buildDirectory.file("verification/goTestBindingSession.ok"))
    commandLine("go", "test", "-count=1", "./...")
}

val javaBinary = File(System.getProperty("java.home"), if (exe.isEmpty()) "bin/java" else "bin/java.exe").absolutePath

// go test's -parallel: the property, or the number of processors up to 16 (measured: the suite stops speeding up beyond that).
val goParallel = providers.gradleProperty("kestrel.goParallel")
    .orElse(providers.provider { minOf(16, Runtime.getRuntime().availableProcessors()).toString() })

val goTest by tasks.registering(Exec::class) {
    description = "Runs the Go suite of the shared consumer contract against a real host (a child JVM) over the real kfake sidecar."
    group = "verification"
    dependsOn(buildSidecar, hostClasspath)
    workingDir = goDir.asFile
    // Everything the run depends on is declared, so a result is reused only when none of it changed: the Go sources and fixtures
    // (contracts/ is the shared scenario catalogue), the host the suite launches (by content, never by where it is), the sidecar
    // executable it starts, the Go toolchain and the Java and platform the host runs on.
    mustRunAfter(generateRemoteBindings)
    inputs.files(goSources).withPathSensitivity(PathSensitivity.RELATIVE).withPropertyName("sources")
    inputs.files(hostClasspath).withNormalizer(ClasspathNormalizer::class).withPropertyName("hostClasspath")
    inputs.files(buildSidecar.get().outputs.files).withPathSensitivity(PathSensitivity.NONE).withPropertyName("sidecar")
    inputs.property("toolchain", toolchain)
    inputs.property("host", "${System.getProperty("java.vendor")} ${System.getProperty("java.version")} on ${System.getProperty("os.name")} ${System.getProperty("os.arch")}")
    // A filtered run is a different question from the whole suite: the filter is an input, so a filtered pass can never satisfy a
    // full run, and a filtered run is never recorded as reusable (repeating a few rows is how a flaky test is hunted).
    inputs.property("filter", providers.gradleProperty("kestrel.goRun").orElse(""))
    // How the suite is run is part of what a result says. The effective parallelism (the property, or the default of the machine) is an
    // input; so is every variable of the environment that the suite or the host it starts reads, and the options a JVM picks up from the
    // environment, none of which is visible in the sources. The environment of the task is the environment of the build, so each of them
    // is declared by value (never by presence in the file system), and a result recorded under one is not reused under another.
    inputs.property("parallel", goParallel)
    for (name in listOf(
        "KESTREL_HOST_TMPDIR", "KESTREL_HOST_PATH", "JAVA_TOOL_OPTIONS", "_JAVA_OPTIONS", "JDK_JAVA_OPTIONS", "GOMAXPROCS", "GORACE", "GODEBUG",
    )) {
        inputs.property("env.$name", providers.environmentVariable(name).orElse(""))
    }
    // The same holds for the other diagnostic runs (repeating every test to hunt a flake, a -json stream written to a file, a host for
    // each test, which is how a failure of the shared host is investigated): they answer a different question, so they are neither
    // recorded as the result of the suite nor served from the cache.
    val diagnostic = providers.provider {
        listOf("kestrel.goRun", "kestrel.goCount", "kestrel.goJson").any { providers.gradleProperty(it).isPresent } ||
            providers.environmentVariable("KESTREL_GO_DEDICATED_HOSTS").isPresent
    }
    // A diagnostic run is recorded as the task's last execution like any other. That it was one is an input, so a normal run after it is a
    // different run and is not satisfied by it (a host for each test, or every test repeated, says nothing about the suite as it is run).
    inputs.property("diagnostic", diagnostic)
    outputs.upToDateWhen { !verifyFresh.get() && !diagnostic.get() }
    // The suite starts real processes and has no input beyond those declared, so a result produced from the same inputs by another
    // checkout is as good as one produced here: eligible for the build cache, except filtered and fresh runs.
    outputs.cacheIf { !verifyFresh.get() && !diagnostic.get() }
    recordsSuccessIn(layout.buildDirectory.file("verification/goTest.ok"))
    doFirst {
        environment("KESTREL_JAVA", javaBinary)
        environment("KESTREL_HOST_CLASSPATH", hostClasspath.files.joinToString(File.pathSeparator) { it.absolutePath })
        environment("KESTREL_SIDECAR_EXECUTABLE", buildSidecar.get().outputs.files.singleFile.absolutePath)
        // -Pkestrel.goRun=<regexp> runs only the matching tests (a way to repeat a few rows; a CI run never sets it).
        val only = providers.gradleProperty("kestrel.goRun").orNull
        // -Pkestrel.goParallel=<n> sets go test's -parallel, the number of tests of a package that run at once (default: the
        // number of processors, at most 16: measured, the suite stops speeding up beyond that). -Pkestrel.goJson=<file> writes
        // the `go test -json` stream there (per-test durations, harness timings) instead of the console.
        val parallel = goParallel.get()
        val json = providers.gradleProperty("kestrel.goJson").orNull
        // -Pkestrel.goCount=<n> repeats every selected test n times in one run, to hunt a flake (see docs/development/test-determinism.md).
        val count = providers.gradleProperty("kestrel.goCount").orNull ?: "1"
        commandLine(
            listOf("go", "test", "-count=$count", "-race", "-parallel", parallel) + (if (only == null) emptyList() else listOf("-run", only)) +
                (if (json == null) emptyList() else listOf("-json")) + "./...",
        )
        if (json != null) standardOutput = FileOutputStream(File(json).also { it.absoluteFile.parentFile.mkdirs() })
    }
}

val goTestRealKafka by tasks.registering(Exec::class) {
    mustRunAfter(generateRemoteBindings)
    description = "Runs the Go harness against the real Kafka backend through a real host (opt-in: needs a Docker daemon, fails without one)."
    group = "verification"
    dependsOn(buildSidecar, realKafkaHostClasspath)
    workingDir = goDir.asFile
    inputs.files(fileTree(goDir) { include("**/*.go", "go.mod", "go.sum"); exclude("build/**") })
    inputs.files(realKafkaHostClasspath)
    // never up to date: whether Docker answers, and what real Kafka does, are not inputs Gradle can see
    outputs.upToDateWhen { false }
    doFirst {
        environment("KESTREL_JAVA", javaBinary)
        environment("KESTREL_HOST_CLASSPATH", realKafkaHostClasspath.files.joinToString(File.pathSeparator) { it.absolutePath })
        environment("KESTREL_SIDECAR_EXECUTABLE", buildSidecar.get().outputs.files.singleFile.absolutePath)
        commandLine("go", "test", "-count=1", "-tags", "realkafka", "-run", providers.gradleProperty("kestrel.realKafkaGoRun").orElse("TestRealKafka_").get(), "-v", "-p", "1", "./conformance/", "./quickstart/")
    }
}

// What a host and its clusters cost a consumer (conformance/perf_lifecycle_test.go), run on demand: wall-clock numbers depend on the machine
// and on what else runs on it, so this is neither part of `check` nor ever served from a cache. Read docs/development/performance.md first.
// -Pkestrel.goBench=<regexp> selects the benchmarks (default: all of them), -Pkestrel.goBenchtime=<Nx|duration> sets -benchtime (default 3x:
// a cold host is seconds, so a few repetitions say more than many).
val goBench by tasks.registering(Exec::class) {
    mustRunAfter(generateRemoteBindings)
    description = "Runs the lifecycle benchmarks (cold host, warm session, concurrent sessions, workload) against a real host (opt-in; reports, asserts no time)."
    group = "verification"
    dependsOn(buildSidecar, hostClasspath)
    workingDir = goDir.asFile
    inputs.files(goSources).withPathSensitivity(PathSensitivity.RELATIVE)
    inputs.files(hostClasspath).withNormalizer(ClasspathNormalizer::class)
    outputs.upToDateWhen { false }
    doFirst {
        environment("KESTREL_JAVA", javaBinary)
        environment("KESTREL_HOST_CLASSPATH", hostClasspath.files.joinToString(File.pathSeparator) { it.absolutePath })
        environment("KESTREL_SIDECAR_EXECUTABLE", buildSidecar.get().outputs.files.singleFile.absolutePath)
        commandLine(
            "go", "test", "-count=1", "-run", "^$", "-bench", providers.gradleProperty("kestrel.goBench").orElse("Lifecycle").get(),
            "-benchtime", providers.gradleProperty("kestrel.goBenchtime").orElse("3x").get(), "-timeout", "30m", "./conformance/",
        )
    }
}

// Managed execution from a Go consumer (#344): the host installs the optional Kafka provider and the Go test only lists, validates,
// creates and observes a run; it implements no workload. Opt-in (the tag managed), over the real kfake sidecar, no Docker.
val goTestManaged by tasks.registering(Exec::class) {
    mustRunAfter(generateRemoteBindings)
    description = "Runs the Go managed-execution consumer test against a host that installs the optional Kafka provider."
    group = "verification"
    dependsOn(buildSidecar, managedHostClasspath)
    workingDir = goDir.asFile
    inputs.files(fileTree(goDir) { include("**/*.go", "go.mod", "go.sum"); exclude("build/**") })
    inputs.files(managedHostClasspath)
    outputs.upToDateWhen { false }
    doFirst {
        environment("KESTREL_JAVA", javaBinary)
        environment("KESTREL_HOST_CLASSPATH", managedHostClasspath.files.joinToString(File.pathSeparator) { it.absolutePath })
        environment("KESTREL_SIDECAR_EXECUTABLE", buildSidecar.get().outputs.files.singleFile.absolutePath)
        commandLine("go", "test", "-count=1", "-timeout", "40m", "-tags", "managed", "-run", "TestManaged_|TestWorkflowManaged_", "-v", "-p", "1", "./conformance/", "./workflows/")
    }
}

tasks.named("check") { dependsOn(checkRemoteBindings, goVet, goTest, goTestBindingSession) }
