// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// The Go kfake backend is a standalone Go module. Gradle does not build its logic; it does the
// two things that need the Java-side toolchain pins, so a clean checkout and CI need nothing
// installed beyond Go itself:
//
//  * generateGoWire: compile kestrel-protocol's .proto for Go with the same pinned protoc the Java
//    adapter uses (a Maven artifact) and with protoc-gen-go and protoc-gen-go-grpc built from the
//    versions pinned in go.mod (`tool` directives). Nothing generated is checked in.
//  * buildSidecar: build the sidecar executable the Java contract tests launch.
//
// goVet and goTest run the Go checks CI runs, so `./gradlew build` is the one command.
plugins {
    base
}

val protoc: Configuration by configurations.creating
val protoIncludes: Configuration by configurations.creating

// The platform classifier of the native protoc binary, chosen from the build machine.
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
    // Carries google/protobuf/*.proto, which the schema imports.
    protoIncludes(libs.protobuf.java)
}

val goDir = layout.projectDirectory
val protoDir = rootProject.layout.projectDirectory.dir("kestrel-protocol/src/main/proto")
val wireDir = goDir.dir("internal/wire")
val toolsDir = layout.buildDirectory.dir("gotools")
val exe = if (System.getProperty("os.name").lowercase().contains("win")) ".exe" else ""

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

val generateGoWire by tasks.registering(Exec::class) {
    description = "Generates the Go bindings of the control protocol into internal/wire (not checked in)."
    dependsOn(goTools, unpackProtoIncludes)
    workingDir = goDir.asFile
    inputs.dir(protoDir).withPathSensitivity(PathSensitivity.RELATIVE).withPropertyName("proto")
    inputs.files(protoc).withPathSensitivity(PathSensitivity.NONE).withPropertyName("protoc")
    // What generates the bindings, by content: the generator executables goTools built (not only the pins they are built from) and the
    // imported schema files unpackProtoIncludes copied. dependsOn orders the tasks; it does not make their outputs inputs.
    inputs.dir(toolsDir).withPathSensitivity(PathSensitivity.NONE).withPropertyName("generators")
    inputs.dir(layout.buildDirectory.dir("protoc-include")).withPathSensitivity(PathSensitivity.RELATIVE).withPropertyName("protoIncludes")
    inputs.files(goDir.file("go.mod"), goDir.file("go.sum")).withPathSensitivity(PathSensitivity.RELATIVE).withPropertyName("generatorPins")
    inputs.property("toolchain", toolchain)
    outputs.dir(wireDir)
    // Deterministic from the inputs above and holds nothing but the generated files, so a checkout with the same inputs restores them.
    outputs.cacheIf { true }
    doFirst {
        val protocExe = protoc.singleFile
        protocExe.setExecutable(true)
        wireDir.asFile.deleteRecursively()
        commandLine(
            protocExe.absolutePath,
            "-I", protoDir.asFile.absolutePath,
            "-I", layout.buildDirectory.dir("protoc-include").get().asFile.absolutePath,
            "--plugin=protoc-gen-go=" + toolsDir.get().asFile.absolutePath + File.separator + "protoc-gen-go" + exe,
            "--plugin=protoc-gen-go-grpc=" + toolsDir.get().asFile.absolutePath + File.separator + "protoc-gen-go-grpc" + exe,
            "--go_out=.", "--go_opt=module=github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake",
            "--go-grpc_out=.", "--go-grpc_opt=module=github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake",
            protoDir.file("kestrel/control/v1/control.proto").asFile.absolutePath,
        )
    }
}

// --- Task contracts -------------------------------------------------------------------------------------------------
//
// What each Go task is declared to depend on, so Gradle reuses a result only when everything it could depend on is unchanged
// and never because something it reads was invisible to it.
//
//  * toolchain: `go env` of the version, target, cgo and flags. A different Go, GOOS/GOARCH, CGO_ENABLED or GOFLAGS is a
//    different build and a different test run, and none of them is visible in the sources.
//  * goSources: every file of the module that is not build output. A verification task (vet, test) may read any of them,
//    including test fixtures, so it is invalidated by any of them.
//  * goProductionSources: what the sidecar executable is built from. A conservative SUPERSET of its import graph that leaves
//    out only what is proven not to be in it: test files, the feasibility spike and its command (the sidecar's import graph
//    holds no spike package; kestrel-dist's verifySidecarImportGraph and internal/boundaries enforce it). It is a path filter,
//    not a handwritten list of packages, so a new production package is picked up without an edit here. Every go.mod and go.sum
//    is included: third_party/kfake is a separate module that the `replace` directive in go.mod points to.
//  * -Pkestrel.verify.fresh: the mandatory fresh verification. Vet and test run, `-count=1`, whatever was recorded before.
//
// A failed or interrupted run is never reused: Gradle records a task as up to date only after it succeeded. The marker file a
// verification task declares as its output is written only on success (and deleted first), so it exists to give Gradle
// something to track, and to make a verification result something a build cache entry can hold.
val verifyFresh = providers.gradleProperty("kestrel.verify.fresh").map { it != "false" }.orElse(false)
val goSources = fileTree(goDir) { exclude("build/**") }
// Every file of the module that a build can read (a package's Go, assembly, C and header files, an embedded asset, a go.mod or go.sum)
// except what is proven not to be in the sidecar: build output, test files and their fixtures, the feasibility spike and its command,
// and documentation and scripts. It is a path filter and not a list of file types or packages, so production code that gains assembly,
// a C dependency or a //go:embed asset is covered without an edit here.
val goProductionSources = fileTree(goDir) {
    exclude("build/**", "**/*_test.go", "**/testdata/**", "spike/**", "cmd/spike-broker/**", "**/*.md", "**/*.sh", "**/PATCHES.md")
}
// Shared with the cross-compiled sidecars of kestrel-dist, which must be built from exactly the same sources.
extra["goProductionSources"] = goProductionSources
extra["goToolchain"] = toolchain

fun Exec.recordsSuccessIn(marker: Provider<RegularFile>) {
    outputs.file(marker)
    doFirst { marker.get().asFile.delete() }
    doLast { marker.get().asFile.apply { parentFile.mkdirs(); writeText("ok\n") } }
}

val buildSidecar by tasks.registering(Exec::class) {
    description = "Builds the sidecar executable that the Java contract tests launch."
    dependsOn(generateGoWire)
    workingDir = goDir.asFile
    inputs.files(goProductionSources).withPathSensitivity(PathSensitivity.RELATIVE).withPropertyName("productionSources")
    inputs.property("toolchain", toolchain)
    // The version is stamped from the single release version, so the executable reports what the Java
    // artifacts it is tested with are.
    inputs.property("version", project.version.toString())
    outputs.file(layout.buildDirectory.file("kestrel-kfake$exe"))
    // -trimpath and no VCS stamp keep the executable independent of where the checkout is, so two worktrees with the same
    // inputs build the same bytes (and a result keyed on this file's content can be reused between them).
    commandLine(
        "go", "build", "-trimpath", "-buildvcs=false", "-ldflags", "-X main.version=${project.version}",
        "-o", layout.buildDirectory.file("kestrel-kfake$exe").get().asFile.absolutePath, "./cmd/kestrel-kfake",
    )
}

val goVet by tasks.registering(Exec::class) {
    description = "Vets the whole Go module, tests and spike included."
    group = "verification"
    dependsOn(generateGoWire)
    workingDir = goDir.asFile
    inputs.files(goSources).withPathSensitivity(PathSensitivity.RELATIVE).withPropertyName("sources")
    inputs.property("toolchain", toolchain)
    outputs.upToDateWhen { !verifyFresh.get() }
    recordsSuccessIn(layout.buildDirectory.file("verification/goVet.ok"))
    commandLine("go", "vet", "./...")
}

val goTest by tasks.registering(Exec::class) {
    description = "Runs the Go tests of the module with the race detector."
    group = "verification"
    dependsOn(generateGoWire)
    workingDir = goDir.asFile
    inputs.files(goSources).withPathSensitivity(PathSensitivity.RELATIVE).withPropertyName("sources")
    inputs.property("toolchain", toolchain)
    // Reused when nothing it can read has changed, as Go's own test cache does. It is deliberately NOT eligible for the build
    // cache: some tests probe the machine (a Docker daemon), which no input describes, so another checkout's pass says nothing
    // about this one.
    outputs.upToDateWhen { !verifyFresh.get() }
    recordsSuccessIn(layout.buildDirectory.file("verification/goTest.ok"))
    // -race needs cgo and a C compiler, as in CI; the recorder's guarantees are about concurrency.
    doFirst {
        commandLine(listOf("go", "test", "-race") + (if (verifyFresh.get()) listOf("-count=1") else emptyList()) + "./...")
    }
}

tasks.named("check") { dependsOn(goVet, goTest) }
tasks.named("assemble") { dependsOn(buildSidecar) }
