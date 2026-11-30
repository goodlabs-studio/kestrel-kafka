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
}

val goDir = layout.projectDirectory
val protoDir = rootProject.layout.projectDirectory.dir("kestrel-protocol/src/main/proto")
val bindingsDir = goDir.dir("remotev1")
val toolsDir = layout.buildDirectory.dir("gotools")
val exe = if (System.getProperty("os.name").lowercase().contains("win")) ".exe" else ""
val modulePath = "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go"

val goTools by tasks.registering(Exec::class) {
    description = "Builds protoc-gen-go and protoc-gen-go-grpc at the versions pinned in go.mod."
    workingDir = goDir.asFile
    inputs.files(goDir.file("go.mod"), goDir.file("go.sum"))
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
    outputs.dir(bindingsDir)
    doFirst {
        // The directory is also a Go module (go.mod, go.sum, README.md): only the generated sources are replaced.
        bindingsDir.asFile.listFiles().orEmpty().filter { it.name.endsWith(".go") }.forEach { it.delete() }
        commandLine(protocCommand(goDir.asFile))
    }
}

// What a Go task of this module is declared to depend on (see kestrel-backends/kfake/build.gradle.kts for the reasoning): the
// sources and every other file of the module (a verification task may read any), the Go toolchain and target, and, for the suite,
// the host and the sidecar it runs against. -Pkestrel.verify.fresh is the mandatory fresh verification: nothing recorded is reused.
val verifyFresh = providers.gradleProperty("kestrel.verify.fresh").map { it != "false" }.orElse(false)
val toolchain = providers.exec {
    commandLine("go", "env", "GOVERSION", "GOOS", "GOARCH", "CGO_ENABLED", "GOFLAGS", "GOEXPERIMENT", "GOTOOLCHAIN")
}.standardOutput.asText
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
    inputs.dir(protoDir.dir("kestrel/remote")).withPathSensitivity(PathSensitivity.RELATIVE).withPropertyName("schema")
    inputs.dir(bindingsDir).withPathSensitivity(PathSensitivity.RELATIVE).withPropertyName("committedBindings")
    inputs.files(protoc).withPathSensitivity(PathSensitivity.NONE).withPropertyName("protoc")
    // The generator plugins are built from the versions pinned here, with this toolchain.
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
    inputs.files(goSources).withPathSensitivity(PathSensitivity.RELATIVE).withPropertyName("sources")
    inputs.property("toolchain", toolchain)
    outputs.upToDateWhen { !verifyFresh.get() }
    recordsSuccessIn(layout.buildDirectory.file("verification/goVet.ok"))
    commandLine("go", "vet", "./...")
}

val javaBinary = File(System.getProperty("java.home"), if (exe.isEmpty()) "bin/java" else "bin/java.exe").absolutePath

val goTest by tasks.registering(Exec::class) {
    description = "Runs the Go suite of the shared consumer contract against a real host (a child JVM) over the real kfake sidecar."
    group = "verification"
    dependsOn(buildSidecar, hostClasspath)
    workingDir = goDir.asFile
    // Everything the run depends on is declared, so a result is reused only when none of it changed: the Go sources and fixtures
    // (contracts/ is the shared scenario catalogue), the host the suite launches (by content, never by where it is), the sidecar
    // executable it starts, the Go toolchain and the Java and platform the host runs on.
    inputs.files(goSources).withPathSensitivity(PathSensitivity.RELATIVE).withPropertyName("sources")
    inputs.files(hostClasspath).withNormalizer(ClasspathNormalizer::class).withPropertyName("hostClasspath")
    inputs.files(buildSidecar.get().outputs.files).withPathSensitivity(PathSensitivity.NONE).withPropertyName("sidecar")
    inputs.property("toolchain", toolchain)
    inputs.property("host", "${System.getProperty("java.vendor")} ${System.getProperty("java.version")} on ${System.getProperty("os.name")} ${System.getProperty("os.arch")}")
    // A filtered run is a different question from the whole suite: the filter is an input, so a filtered pass can never satisfy a
    // full run, and a filtered run is never recorded as reusable (repeating a few rows is how a flaky test is hunted).
    inputs.property("filter", providers.gradleProperty("kestrel.goRun").orElse(""))
    // The same holds for the other diagnostic runs (repeating every test to hunt a flake, a -json stream written to a file): they
    // answer a different question, so they are neither recorded as the result of the suite nor served from the cache.
    val diagnostic = providers.provider { listOf("kestrel.goRun", "kestrel.goCount", "kestrel.goJson").any { providers.gradleProperty(it).isPresent } }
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
        val parallel = providers.gradleProperty("kestrel.goParallel").orNull
            ?: minOf(16, Runtime.getRuntime().availableProcessors()).toString()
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
        commandLine("go", "test", "-count=1", "-tags", "realkafka", "-run", "TestRealKafka_", "-v", "./conformance/")
    }
}

tasks.named("check") { dependsOn(checkRemoteBindings, goVet, goTest) }
