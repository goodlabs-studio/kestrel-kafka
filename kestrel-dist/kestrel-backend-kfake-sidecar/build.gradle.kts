// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

import java.io.File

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

// Third-party notices of the compiled executables. What is redistributed is what the linker put in the binary, so the notices are
// derived from the Go package graph the executable is built from for that GOOS/GOARCH (not from go.mod, which also lists what is
// only tested or only needed on other platforms) with google/go-licenses: its licence classifier identifies the licence of each
// package's module, and it finds the nested licences that a module-root lookup misses (klauspost/compress carries BSD-3-Clause and
// MIT code under an Apache-2.0 root). The Go distribution's own LICENSE and PATENTS are added for the standard library the
// executable links. Unknown licences, and licences outside the reviewed list, fail the build.
val goLicensesVersion = "v1.6.0"
// Permissive licences reviewed for redistribution in a binary with a notice. Anything else (copyleft, unknown, unclassifiable) fails
// the build and needs a person to review that licence before it is added here.
val allowedGoLicenses = listOf("Apache-2.0", "BSD-2-Clause", "BSD-3-Clause", "MIT", "ISC")
val firstPartyGoModule = "github.com/goodlabs-studio/kestrel-kafka/"
val noticeTemplate = layout.projectDirectory.file("src/notices/go-dependencies.tpl")
val toolsDir = layout.buildDirectory.dir("tools")
val hostGoos = System.getProperty("os.name").lowercase().let { if (it.contains("win")) "windows" else if (it.contains("mac")) "darwin" else "linux" }
val hostGoarch = System.getProperty("os.arch").lowercase().let { if (it == "aarch64" || it == "arm64") "arm64" else "amd64" }
val goLicensesExe = toolsDir.map { it.file("go-licenses" + if (hostGoos == "windows") ".exe" else "") }

val installGoLicenses by tasks.registering(Exec::class) {
    description = "Installs the pinned go-licenses (build tool only, never distributed) from the Go module cache or proxy."
    inputs.property("version", goLicensesVersion)
    inputs.property("toolchain", goToolchain)
    outputs.file(goLicensesExe)
    environment("GOBIN", toolsDir.get().asFile.absolutePath)
    // The tool runs on this machine, whatever platform a notice task analyses afterwards.
    environment("GOOS", hostGoos)
    environment("GOARCH", hostGoarch)
    environment("CGO_ENABLED", "0")
    commandLine("go", "install", "github.com/google/go-licenses@$goLicensesVersion")
}

/** Runs a tool in [dir] with the given environment; returns its exit code and what it wrote to standard error. Standard output goes to [stdout] when given. */
fun runTool(dir: File, env: Map<String, String>, args: List<String>, stdout: File? = null): Pair<Int, String> {
    val builder = ProcessBuilder(args).directory(dir)
    builder.environment().putAll(env)
    val errFile = File.createTempFile("kestrel-notices", ".err")
    try {
        builder.redirectError(errFile)
        builder.redirectOutput(stdout ?: File.createTempFile("kestrel-notices", ".out").also { it.deleteOnExit() })
        val code = builder.start().waitFor()
        return code to errFile.readText()
    } finally {
        errFile.delete()
    }
}

fun goEnv(goos: String, goarch: String) = mapOf("GOOS" to goos, "GOARCH" to goarch, "CGO_ENABLED" to "0")

/**
 * Runs go-licenses for one platform and assembles the notice tree that goes into that platform's jar: the licence gate first (unknown or
 * unreviewed licences fail), then the licence and notice files by package path, the package index, and the Go distribution's LICENSE and PATENTS.
 */
fun generateGoNotices(exe: File, moduleDir: File, out: File, goos: String, goarch: String, allowed: List<String>, firstParty: String, template: File) {
    out.deleteRecursively()
    out.mkdirs()
    val env = goEnv(goos, goarch)
    val target = "./cmd/kestrel-kfake"
    val check = runTool(moduleDir, env, listOf(exe.absolutePath, "check", "--ignore", firstParty, "--allowed_licenses=" + allowed.joinToString(","), target))
    if (check.first != 0) {
        throw GradleException(
            "the sidecar for $goos/$goarch is compiled from Go packages whose licence is unknown or not on the reviewed list (${allowed.joinToString(", ")}).\n" +
                check.second.lines().filter { !it.startsWith("W") && it.contains("icense", ignoreCase = true) }.joinToString("\n") + "\n" +
                "Review the licence of the package named above. Add its SPDX identifier to allowedGoLicenses in " +
                "kestrel-dist/kestrel-backend-kfake-sidecar/build.gradle.kts only if it permits redistribution in a binary with a notice; " +
                "otherwise remove the dependency.",
        )
    }
    val save = runTool(moduleDir, env, listOf(exe.absolutePath, "save", "--ignore", firstParty, "--save_path", File(out, "modules").absolutePath, target))
    if (save.first != 0) throw GradleException("go-licenses could not save the licences of the sidecar for $goos/$goarch:\n${save.second}")
    val raw = File(out, "GO-DEPENDENCIES.raw")
    val report = runTool(moduleDir, env, listOf(exe.absolutePath, "report", "--ignore", firstParty, "--template", template.absolutePath, target), raw)
    if (report.first != 0) throw GradleException("go-licenses could not report the packages of the sidecar for $goos/$goarch:\n${report.second}")
    fun goEnvValue(name: String): String {
        val tmp = File.createTempFile("kestrel-goenv", ".txt")
        try {
            val r = runTool(moduleDir, emptyMap(), listOf("go", "env", name), tmp)
            if (r.first != 0) throw GradleException("go env $name failed: ${r.second}")
            return tmp.readText().trim()
        } finally {
            tmp.delete()
        }
    }
    val goroot = goEnvValue("GOROOT")
    val goVersion = goEnvValue("GOVERSION")
    val std = File(out, "go-standard-library").also { it.mkdirs() }
    for (name in listOf("LICENSE", "PATENTS")) {
        val source = File(goroot, name)
        if (!source.isFile) throw GradleException("the Go distribution at $goroot has no $name, so the standard library the executable links cannot be noticed")
        source.copyTo(File(std, name))
    }
    // Sorted, unix line endings and no machine-specific path, so the jar stays reproducible.
    val lines = raw.readLines().filter { it.isNotBlank() }.sorted()
    raw.delete()
    File(out, "GO-DEPENDENCIES.txt").writeText(
        "# Go packages compiled into the kestrel-kfake executable for $goos/$goarch (package, tab, SPDX licence of its module or package).\n" +
            "# Licence and notice files are under modules/ by package path; the standard library ($goVersion) is under go-standard-library/.\n" +
            "# Derived by go-licenses $goLicensesVersion from the compiled package graph; do not edit.\n" +
            lines.joinToString("\n", postfix = "\n"),
    )
}

val sidecarNotices = platforms.associate { (id, goos, goarch) ->
    id to tasks.register("sidecarNotices-$id") {
        description = "Derives the third-party notices of the $id executable from its compiled Go packages."
        dependsOn(installGoLicenses, ":kestrel-backends:kfake:generateGoWire")
        val exe = goLicensesExe
        val dir = goDir
        val notices = out.map { it.dir("notices/$id") }
        inputs.files(exe)
        inputs.files(noticeTemplate)
        inputs.files(goProductionSources).withPathSensitivity(PathSensitivity.RELATIVE).withPropertyName("productionSources")
        inputs.files(dir.file("go.mod"), dir.file("go.sum"), dir.file("third_party/kfake/go.mod"), dir.file("third_party/kfake/go.sum"), dir.file("third_party/kfake/LICENSE"))
        inputs.property("goos", goos)
        inputs.property("goarch", goarch)
        inputs.property("allowed", allowedGoLicenses)
        inputs.property("toolchain", goToolchain)
        outputs.dir(notices)
        doLast {
            generateGoNotices(exe.get().asFile, dir.asFile, notices.get().asFile, goos, goarch, allowedGoLicenses, firstPartyGoModule, noticeTemplate.asFile)
        }
    }
}

// Proves the notice gate refuses what it must: the same analysis with MIT left off the reviewed list has to fail, and it has to
// name the licence, since a gate that cannot fail proves nothing.
val verifySidecarNoticeGateBites by tasks.registering {
    description = "Runs the licence gate with a deliberately shortened reviewed list and requires it to refuse, with an actionable message."
    group = "verification"
    dependsOn(installGoLicenses, ":kestrel-backends:kfake:generateGoWire")
    val exe = goLicensesExe
    val dir = goDir
    inputs.files(exe)
    inputs.files(goProductionSources).withPathSensitivity(PathSensitivity.RELATIVE).withPropertyName("productionSources")
    inputs.property("toolchain", goToolchain)
    val marker = out.map { it.file("notice-gate-bites.txt") }
    outputs.file(marker)
    doLast {
        val result = runCatching {
            generateGoNotices(exe.get().asFile, dir.asFile, File(temporaryDir, "refused"), "linux", "amd64", listOf("Apache-2.0", "BSD-3-Clause"), firstPartyGoModule, noticeTemplate.asFile)
        }.exceptionOrNull() ?: throw GradleException("the licence gate accepted a package graph with a licence (MIT) that is not on the reviewed list: it cannot fail")
        if (!result.message.orEmpty().contains("MIT") || !result.message.orEmpty().contains("allowedGoLicenses")) {
            throw GradleException("the licence gate refused, but not by naming the licence that is off the list and what to do about it:\n${result.message}")
        }
        marker.get().asFile.also { it.parentFile.mkdirs() }.writeText("refused as required\n")
    }
}

val platformJars = platforms.map { (id, goos, _) ->
    tasks.register<Jar>("sidecarJar-$id") {
        archiveBaseName.set("kestrel-backend-kfake-sidecar")
        archiveClassifier.set(id)
        from(buildTasks.getValue(id)) { into("META-INF/kestrel/sidecar/$id") }
        from(sidecarNotices.getValue(id)) { into("META-INF/kestrel/third-party/go") }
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
        // The vendored kfake (BSD-3-Clause, modified): its source is in the jar, so its licence, the record of the modifications and the
        // module files the `replace` in go.mod points at are too.
        include("third_party/kfake/LICENSE", "third_party/kfake/PATCHES.md", "third_party/kfake/go.mod", "third_party/kfake/go.sum")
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
