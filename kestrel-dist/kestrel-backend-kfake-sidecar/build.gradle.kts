// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// kestrel-backend-kfake-sidecar (ADR-0008, C): the kfake sidecar as platform-classified artifacts, one
// jar per supported platform holding the executable at a fixed resource path. The consumer declares the
// one for their platform; the launcher finds it on the test runtime classpath.
//
// The executables are cross-compiled here, without cgo (the race detector needs cgo and runs in the
// Go tests, not in the shipped binary), reproducibly (-trimpath, no build id), and stamped with the
// single release version. Only the cmd/kestrel-kfake import graph is built, so the feasibility spike
// is never packaged (#12); the distribution checks prove that.
plugins {
    base
    `maven-publish`
}

val kestrelDescription by extra("KESTREL kfake sidecar executable for one platform. Declared by a consumer as a test runtime dependency with the classifier of its platform.")

/** The platforms ADR-0008 proposes: classifier, GOOS, GOARCH. */
val platforms = listOf(
    Triple("linux-amd64", "linux", "amd64"),
    Triple("linux-arm64", "linux", "arm64"),
    Triple("darwin-arm64", "darwin", "arm64"),
    Triple("darwin-amd64", "darwin", "amd64"),
    Triple("windows-amd64", "windows", "amd64"),
)

evaluationDependsOn(":kestrel-backends:kfake")
val goDir = project(":kestrel-backends:kfake").layout.projectDirectory
// What the sidecar is built from, declared once by the Go module: a superset of its import graph without tests and the spike.
@Suppress("UNCHECKED_CAST")
val goProductionSources = project(":kestrel-backends:kfake").extra["goProductionSources"] as FileTree
@Suppress("UNCHECKED_CAST")
val goToolchain = project(":kestrel-backends:kfake").extra["goToolchain"] as Provider<String>
val out = layout.buildDirectory.dir("sidecar")
val releaseVersion = project.version.toString()

fun executableName(goos: String) = if (goos == "windows") "kestrel-kfake.exe" else "kestrel-kfake"

// cacheable: false for the second build that proves reproducibility. It has the same inputs as the first, so a cache entry
// would hand it the first build's bytes, and two copies of one file prove nothing.
fun goBuildTask(name: String, goos: String, goarch: String, output: Provider<RegularFile>, cacheable: Boolean = true) =
    tasks.register<Exec>(name) {
        description = "Cross-compiles the sidecar for $goos/$goarch."
        dependsOn(":kestrel-backends:kfake:generateGoWire")
        workingDir = goDir.asFile
        inputs.files(goProductionSources).withPathSensitivity(PathSensitivity.RELATIVE).withPropertyName("productionSources")
        inputs.property("version", releaseVersion)
        inputs.property("goos", goos)
        inputs.property("goarch", goarch)
        inputs.property("cgo", "0")
        inputs.property("toolchain", goToolchain)
        // Reproducible by construction (-trimpath, no build id, no VCS stamp), so the same inputs give the same bytes in any checkout.
        outputs.file(output)
        if (cacheable) outputs.cacheIf { true }
        environment("GOOS", goos)
        environment("GOARCH", goarch)
        environment("CGO_ENABLED", "0")
        commandLine(
            "go", "build", "-trimpath", "-buildvcs=false",
            "-ldflags", "-s -w -buildid= -X main.version=$releaseVersion",
            "-o", output.get().asFile.absolutePath, "./cmd/kestrel-kfake",
        )
    }

val buildTasks = platforms.associate { (id, goos, goarch) ->
    id to goBuildTask("buildSidecar-$id", goos, goarch, out.map { it.file("$id/${executableName(goos)}") })
}

// A second build of one platform into another directory, to prove the executable is reproducible.
val rebuildLinux = goBuildTask("rebuildSidecar-linux-amd64", "linux", "amd64", out.map { it.file("rebuild/kestrel-kfake") }, cacheable = false)

val sidecarChecksums by tasks.registering {
    description = "Records the SHA-256 of every packaged executable: what the launcher verifies before it runs one."
    dependsOn(buildTasks.values)
    // Declared, so a rebuilt executable or another version can never leave stale checksums behind.
    inputs.files(buildTasks.values.map { it.map { task -> task.outputs.files } })
    inputs.property("version", releaseVersion)
    val file = out.map { it.file("sidecar-checksums.properties") }
    outputs.file(file)
    doLast {
        val lines = platforms.map { (id, goos, _) ->
            val exe = out.get().file("$id/${executableName(goos)}").asFile
            val digest = java.security.MessageDigest.getInstance("SHA-256").digest(exe.readBytes())
            "$id=" + digest.joinToString("") { "%02x".format(it) }
        }
        file.get().asFile.writeText("# SHA-256 of the sidecar executables, by platform (release $releaseVersion)\n" + lines.joinToString("\n") + "\n")
    }
}

val platformJars = platforms.map { (id, goos, _) ->
    tasks.register<Jar>("sidecarJar-$id") {
        archiveBaseName.set("kestrel-backend-kfake-sidecar")
        archiveClassifier.set(id)
        from(buildTasks.getValue(id)) { into("META-INF/kestrel/sidecar/$id") }
        // The launcher marks the extracted file executable itself; a jar cannot be trusted to keep the bit.
    }
}

// Central requires a main jar, sources and Javadoc for every component. The main jar says what the
// classified jars are; the sources are the Go sources; there is no Javadoc for Go.
val sidecarJar by tasks.registering(Jar::class) {
    archiveBaseName.set("kestrel-backend-kfake-sidecar")
    from(layout.projectDirectory.dir("src/main/resources"))
}

val sourcesJar by tasks.registering(Jar::class) {
    archiveBaseName.set("kestrel-backend-kfake-sidecar")
    archiveClassifier.set("sources")
    from(goDir) {
        include("**/*.go", "go.mod", "go.sum", "README.md")
        exclude("build/**", "internal/wire/**", "spike/**", "cmd/spike-broker/**")
    }
    from(rootProject.layout.projectDirectory.dir("kestrel-protocol/src/main/proto")) { into("proto") }
}

val javadocJar by tasks.registering(Jar::class) {
    archiveBaseName.set("kestrel-backend-kfake-sidecar")
    archiveClassifier.set("javadoc")
    from(layout.projectDirectory.dir("src/javadoc"))
}

apply(from = rootProject.file("kestrel-dist/publishing.gradle.kts"))

configure<PublishingExtension> {
    publications {
        create<MavenPublication>("maven") {
            artifact(sidecarJar)
            artifact(sourcesJar)
            artifact(javadocJar)
            platforms.forEachIndexed { i, (id, _, _) ->
                artifact(platformJars[i]) { classifier = id }
            }
        }
    }
}
