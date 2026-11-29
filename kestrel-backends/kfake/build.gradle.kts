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

val generateGoWire by tasks.registering(Exec::class) {
    description = "Generates the Go bindings of the control protocol into internal/wire (not checked in)."
    dependsOn(goTools, unpackProtoIncludes)
    workingDir = goDir.asFile
    inputs.dir(protoDir)
    inputs.files(protoc)
    outputs.dir(wireDir)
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

val buildSidecar by tasks.registering(Exec::class) {
    description = "Builds the sidecar executable that the Java contract tests launch."
    dependsOn(generateGoWire)
    workingDir = goDir.asFile
    inputs.files(fileTree(goDir) { include("**/*.go", "go.mod", "go.sum"); exclude("build/**") })
    outputs.file(layout.buildDirectory.file("kestrel-kfake$exe"))
    // The version is stamped from the single release version, so the executable reports what the Java
    // artifacts it is tested with are.
    commandLine(
        "go", "build", "-ldflags", "-X main.version=${project.version}",
        "-o", layout.buildDirectory.file("kestrel-kfake$exe").get().asFile.absolutePath, "./cmd/kestrel-kfake",
    )
}

val goVet by tasks.registering(Exec::class) {
    dependsOn(generateGoWire)
    workingDir = goDir.asFile
    commandLine("go", "vet", "./...")
}

val goTest by tasks.registering(Exec::class) {
    dependsOn(generateGoWire)
    workingDir = goDir.asFile
    // -race needs cgo and a C compiler, as in CI; the recorder's guarantees are about concurrency.
    commandLine("go", "test", "-race", "./...")
}

tasks.named("check") { dependsOn(goVet, goTest) }
tasks.named("assemble") { dependsOn(buildSidecar) }
