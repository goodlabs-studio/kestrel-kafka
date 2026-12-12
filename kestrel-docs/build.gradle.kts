// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// The documentation build (#242). One entry point, `./gradlew docs`, and nothing generated is checked in:
//
//  * Java reference: Javadoc over the packages kestrel-dist/package-classification.txt designates public, split
//    into three surfaces (the Java consumer API, the backend SPI, the Java remote host) that are never mixed.
//  * Protobuf reference: protoc-gen-doc, driven by Buf, over the versioned .proto files (the remote consumer API
//    and, separately, the internal sidecar protocol), as Markdown and JSON.
//  * Site: MkDocs Material over the repository's own Markdown (docs/) plus the generated references.
//
// Buf and protoc-gen-doc are Go programs built from the versions pinned in tools/go.mod (checked by go.sum);
// MkDocs and its dependencies are installed into build/docs/venv from the hash-pinned requirements.txt. Only
// Go, Python 3 and a JDK are needed; nothing is installed globally. Everything lands under build/docs.
import java.io.ByteArrayOutputStream
import java.net.URI

plugins {
    base
    `java-base`
}

val javaRelease = providers.gradleProperty("kestrel.javaRelease").get().toInt()
val isWindows = System.getProperty("os.name").lowercase().contains("win")
val exe = if (isWindows) ".exe" else ""

val docsBuild = layout.buildDirectory.dir("docs")
val toolsOut = docsBuild.map { it.dir("tools") }
val generated = docsBuild.map { it.dir("generated") }
val stageDir = docsBuild.map { it.dir("stage") }
val siteDir = docsBuild.map { it.dir("site") }
// Empty for the downloadable/local site; set the absolute public URL only for a hosted build.
val docsSiteUrl = providers.gradleProperty("kestrel.docs.siteUrl").orElse("")
// The coordinated version is always shown; the source revision only when the publication names the commit it builds, so a
// local or CI build of the same tree stays reproducible.
val docsVersion = providers.fileContents(rootProject.layout.projectDirectory.file("version.txt")).asText.map { it.trim() }
val docsRevision = providers.gradleProperty("kestrel.docs.revision").orElse("")
val repoRoot = rootProject.layout.projectDirectory
val protocolDir = repoRoot.dir("kestrel-protocol")
val protoRoot = protocolDir.dir("src/main/proto")

// ---------------------------------------------------------------------------------------------------------
// Java reference
// ---------------------------------------------------------------------------------------------------------

val javadocClasspath: Configuration by configurations.creating {
    isCanBeConsumed = false
    isCanBeResolved = true
    attributes {
        attribute(Usage.USAGE_ATTRIBUTE, objects.named(Usage.JAVA_RUNTIME))
        attribute(Category.CATEGORY_ATTRIBUTE, objects.named(Category.LIBRARY))
    }
}

// Every production Java module, discovered from the project graph (the rule the architecture tests use: a leaf project
// with the Java library plugin, outside :kestrel-tests, :kestrel-dist and :kestrel-spikes), so a new module with
// classified public packages is documented, or fails the build as an unassigned package, and is never silently left out.
val sourceModules: List<String> = rootProject.subprojects
    .filter { module ->
        module !== project && module.childProjects.isEmpty() && module.plugins.hasPlugin("java-library") &&
            listOf(":kestrel-tests", ":kestrel-dist", ":kestrel-spikes").none { module.path == it || module.path.startsWith("$it:") }
    }
    .map { it.path }
    .sorted()

dependencies {
    sourceModules.forEach { javadocClasspath(project(it)) }
    // JUnit's own annotations (@API) are compile-time only in its artifacts; Javadoc needs them to read the adapter.
        javadocClasspath(libs.apiguardian)
}

// The classification is the one list of what is public API (ADR-0008, #114). It is read, never copied.
val classification = repoRoot.file("kestrel-dist/package-classification.txt")

/** One line of the classification: the kind (an API level, or internal) and the package pattern. */
class ClassificationEntry(val kind: String, val pattern: String)

fun parseClassification(): List<ClassificationEntry> =
    classification.asFile.readLines().map { it.trim() }.filter { it.isNotEmpty() && !it.startsWith("#") }.map { line ->
        val parts = line.split(Regex("\\s+"), limit = 2)
        if (parts[0] !in listOf("public-consumer", "public-authoring", "public-spi", "internal")) {
            throw GradleException("package-classification.txt: unknown kind '${parts[0]}' in: $line")
        }
        ClassificationEntry(parts[0], parts[1])
    }

// The same meaning as the ArchUnit package patterns the architecture tests use: a name is that package,
// `x..` is x and everything below it, and `..x..` is any package with a segment x.
fun packageMatches(pkg: String, pattern: String): Boolean = when {
    pattern.startsWith("..") && pattern.endsWith("..") ->
        ".$pkg.".contains(".${pattern.removePrefix("..").removeSuffix("..")}.")
    pattern.endsWith("..") -> pkg == pattern.removeSuffix("..") || pkg.startsWith(pattern.removeSuffix("..") + ".")
    else -> pkg == pattern
}

/** A surface documents the packages of the API levels it lists: the consumer API is the consumer and authoring levels, the SPI is the spi level. */
class Surface(val id: String, val title: String, val levels: Set<String>, val patterns: List<String>)

// Which public package belongs to which surface. The classification says what is public; this says what each
// public package is FOR. A public package that is in none of the surfaces (or in two) fails the build, so a new
// package is a decision taken here, in the same PR, exactly as it is in the classification.
val rootPackage = "studio.goodlabs.kafka.kestrel"
val surfaces = listOf(
    Surface(
        "java-api", "Java consumer API", setOf("public-consumer", "public-authoring"),
        listOf(
            "$rootPackage.domain..", "$rootPackage.application.port", "$rootPackage.application.port.in", "$rootPackage.bootstrap",
            "$rootPackage.adapters.junit5", "$rootPackage.api", "$rootPackage.api.authoring",
            // the canonical definition digest of a run's provenance (#525)
            "$rootPackage.definition",
        ),
    ),
    Surface(
        "backend-spi", "Backend SPI and adapters", setOf("public-spi"),
        listOf(
            "$rootPackage.application.port.out", "$rootPackage.api.spi", "$rootPackage.adapters.compatibility", "$rootPackage.adapters.grpc",
            // the optional native Kafka client executor of the managed Java actor API (an OperationBinding)
            "$rootPackage.adapters.kafkaactors",
            // the real Kafka backend (ADR-0021): its provider, the provisioner port, and the managed provisioner
            "$rootPackage.backends.kafka", "$rootPackage.backends.kafka.managed",
        ),
    ),
    // The host is a runnable composition, not a library surface: it is classified consumer (nothing of it is stable API) and has its own page.
    Surface("remote-host", "Remote host (Java)", setOf("public-consumer"), listOf("$rootPackage.host")),
)

fun publicSourcesBySurface(): Map<String, List<File>> {
    val entries = parseClassification()
    val publicEntries = entries.filter { it.kind != "internal" }
    val internalPatterns = entries.filter { it.kind == "internal" }.map { it.pattern }
    val result = surfaces.associate { it.id to mutableListOf<File>() }
    for (path in sourceModules) {
        val dir = rootProject.project(path).projectDir.resolve("src/main/java")
        if (!dir.isDirectory) continue
        for (file in dir.walkTopDown().filter { it.isFile && it.extension == "java" }.sortedBy { it.path }) {
            val pkg = file.parentFile.relativeTo(dir).path.replace(File.separatorChar, '.')
            val levels = publicEntries.filter { packageMatches(pkg, it.pattern) }.map { it.kind }.toSet()
            val isPublic = levels.isNotEmpty() && internalPatterns.none { packageMatches(pkg, it) }
            if (!isPublic) continue
            val owners = surfaces.filter { s -> s.patterns.any { packageMatches(pkg, it) } }
            if (owners.size != 1) {
                throw GradleException(
                    "kestrel-docs: public package '$pkg' belongs to ${owners.size} documentation surfaces " +
                        "(${owners.map { it.id }}); it must belong to exactly one: assign it in kestrel-docs/build.gradle.kts",
                )
            }
            // The surface and the level agree: the SPI page documents spi packages and the consumer page consumer and authoring ones, so a
            // package cannot be reclassified in the one file and keep documenting itself on the other audience's page.
            val surface = owners.single()
            if (!surface.levels.containsAll(levels)) {
                throw GradleException(
                    "kestrel-docs: public package '$pkg' is classified $levels but belongs to the documentation surface '${surface.id}' " +
                        "(${surface.levels}); classify it or assign it in kestrel-docs/build.gradle.kts",
                )
            }
            result.getValue(surface.id) += file
        }
    }
    return result
}

// Computed when a documentation task needs it, so a package that is in no surface fails the documentation build and
// not every other Gradle invocation of the repository.
val publicSources: Map<String, List<File>> by lazy { publicSourcesBySurface() }
val javadocDir = generated.map { it.dir("java") }
val consumerSurface = surfaces.first { it.id == "java-api" }

fun registerJavadoc(surface: Surface): TaskProvider<Javadoc> =
    tasks.register<Javadoc>("javadoc-${surface.id}") {
        group = "documentation"
        description = "Javadoc of the ${surface.title} (public packages by kestrel-dist/package-classification.txt)."
        source(provider { publicSources.getValue(surface.id) })
        classpath = javadocClasspath
        setDestinationDir(javadocDir.get().dir(surface.id).asFile)
        title = "KESTREL ${surface.title} ${project.version}"
        javadocTool.set(javaToolchains.javadocToolFor { languageVersion.set(JavaLanguageVersion.of(javaRelease)) })
        (options as StandardJavadocDocletOptions).apply {
            encoding = "UTF-8"
            docEncoding = "UTF-8"
            charSet = "UTF-8"
            windowTitle = "KESTREL ${surface.title}"
            // No timestamp and no link to a published JDK documentation: the output depends on the sources and the
            // pinned JDK only, never on the clock or the network.
            addBooleanOption("notimestamp", true)
            // Broken references and malformed comments fail the build; missing comments do not (the gap report lists
            // them, nothing is invented).
            addStringOption("Xdoclint:all,-missing", "-quiet")
            addBooleanOption("Werror", true)
            if (surface !== consumerSurface) {
                // Relative, so the tree links to its sibling without a host name.
                linksOffline("../${consumerSurface.id}", javadocDir.get().dir(consumerSurface.id).asFile.absolutePath)
            }
        }
        if (surface !== consumerSurface) {
            dependsOn("javadoc-${consumerSurface.id}")
            inputs.dir(javadocDir.map { it.dir(consumerSurface.id) }).withPropertyName("linkedTree")
        }
    }

val javadocTasks = surfaces.map { registerJavadoc(it) }

val javadocExecutable = javaToolchains.javadocToolFor { languageVersion.set(JavaLanguageVersion.of(javaRelease)) }

// The same Javadoc, asked only what has no comment. It is a plain process so that its (very long) output goes to a
// file and is reduced to a report, instead of to the console.
val javadocGaps by tasks.registering(Exec::class) {
    group = "documentation"
    description = "Reports the public elements that have no Javadoc comment (a report only; nothing is invented or failed)."
    val sourcesProvider = provider { publicSources.values.flatten().sortedBy { it.path } }
    inputs.files(sourcesProvider).withPropertyName("sources")
    inputs.files(javadocClasspath)
    val report = docsBuild.map { it.file("reports/javadoc-gaps.txt") }
    val raw = docsBuild.map { it.file("tmp/javadoc-gaps.log") }
    outputs.file(report)
    isIgnoreExitValue = true
    doFirst {
        fun quoted(f: File) = "\"" + f.absolutePath.replace(File.separatorChar, '/') + "\""
        val argFile = docsBuild.get().file("tmp/javadoc-gaps.args").asFile
        argFile.parentFile.mkdirs()
        argFile.writeText(
            (
                listOf(
                    "-encoding UTF-8", "-Xdoclint:missing", "-Xmaxwarns 100000", "-notimestamp", "-quiet",
                    "-d " + quoted(docsBuild.get().dir("tmp/javadoc-gaps").asFile),
                    "-cp " + "\"" + javadocClasspath.files.joinToString(File.pathSeparator) { it.absolutePath.replace(File.separatorChar, '/') } + "\"",
                ) + sourcesProvider.get().map { quoted(it) }
                ).joinToString("\n") + "\n",
        )
        raw.get().asFile.parentFile.mkdirs()
        standardOutput = raw.get().asFile.outputStream()
        errorOutput = standardOutput
        commandLine(javadocExecutable.get().executablePath.asFile.absolutePath, "@" + argFile.absolutePath)
    }
    doLast {
        val root = repoRoot.asFile.absolutePath.replace(File.separatorChar, '/')
        // Each warning is followed by the source line it is about; both are kept, so an entry names its element.
        val all = raw.get().asFile.readLines()
        val lines = all.indices.filter { all[it].contains("warning: no comment") || all[it].contains("warning: no @") }
            .map { i ->
                val where = all[i].replace(File.separatorChar, '/').replace("$root/", "").replace(": warning: no comment", "").replace(": warning: ", ": ")
                where + " | " + all.getOrElse(i + 1) { "" }.trim()
            }
            .distinct().sorted()
        val file = report.get().asFile
        file.parentFile.mkdirs()
        file.writeText(
            "# Public Java elements without a Javadoc comment: ${lines.size} entries (generated by :kestrel-docs:javadocGaps).\n" +
                "# A gap here is a gap in the source. Improve the source comment; never edit this report.\n" +
                lines.joinToString("\n") + "\n",
        )
        logger.lifecycle("kestrel-docs: ${lines.size} public Java elements have no Javadoc comment ($file)")
    }
}

// ---------------------------------------------------------------------------------------------------------
// Protobuf reference
// ---------------------------------------------------------------------------------------------------------

val goTools by tasks.registering(Exec::class) {
    group = "documentation"
    description = "Builds buf and protoc-gen-doc at the versions pinned in tools/go.mod."
    workingDir = layout.projectDirectory.dir("tools").asFile
    inputs.files(layout.projectDirectory.file("tools/go.mod"), layout.projectDirectory.file("tools/go.sum"))
    outputs.dir(toolsOut)
    doFirst { toolsOut.get().asFile.mkdirs() }
    commandLine(
        "go", "build", "-trimpath", "-o", toolsOut.get().asFile.absolutePath + File.separator,
        "github.com/bufbuild/buf/cmd/buf", "github.com/pseudomuto/protoc-gen-doc/cmd/protoc-gen-doc",
    )
}

val buf = toolsOut.map { it.file("buf$exe").asFile.absolutePath }

val protoLint by tasks.registering(Exec::class) {
    group = "documentation"
    description = "buf lint over the versioned protobuf schemas (rules and exceptions in kestrel-protocol/buf.yaml)."
    dependsOn(goTools)
    workingDir = protocolDir.asFile
    inputs.dir(protoRoot)
    inputs.file(protocolDir.file("buf.yaml"))
    outputs.upToDateWhen { false }
    doFirst { commandLine(buf.get(), "lint") }
}

// A baseline that cannot be read is a failure, never a skipped check: a compatibility check that does not run
// protects nothing. The baseline is origin/main (a remote-tracking ref exists in a CI checkout, a local `main` may not), so a shallow clone must fetch it (CI does).
val breakingBaseline = providers.gradleProperty("kestrel.docs.breakingAgainst")
    .orElse("../.git#ref=refs/remotes/origin/main,subdir=kestrel-protocol/src/main/proto")

val protoBreaking by tasks.registering(Exec::class) {
    group = "documentation"
    description = "buf breaking: the schemas against main (WIRE_JSON); override with -Pkestrel.docs.breakingAgainst=<buf input>."
    dependsOn(goTools)
    workingDir = protocolDir.asFile
    inputs.dir(protoRoot)
    inputs.file(protocolDir.file("buf.yaml"))
    outputs.upToDateWhen { false }
    doFirst { commandLine(buf.get(), "breaking", "--against", breakingBaseline.get()) }
}

// Each API gets its own output, so the remote consumer API and the internal sidecar protocol are never one page.
class ProtoApi(val id: String, val path: String)
val protoApis = listOf(
    ProtoApi("remote-v1", "kestrel/remote/v1"),
    ProtoApi("control-v1", "kestrel/control/v1"),
)

val protoOut = generated.map { it.dir("proto") }
val protoGenerationTasks = protoApis.map { api ->
    tasks.register<Exec>("generateProto-${api.id}") {
        group = "documentation"
        description = "protoc-gen-doc (through buf generate): Markdown and JSON reference of ${api.path}."
        dependsOn(goTools, protoLint)
        workingDir = protocolDir.asFile
        inputs.dir(protoRoot.dir(api.path))
        inputs.file(protocolDir.file("buf.yaml"))
        inputs.file(layout.projectDirectory.file("tools/go.mod"))
        val apiOut = protoOut.map { it.dir(api.id) }
        outputs.dir(apiOut)
        doFirst {
            val outDir = apiOut.get().asFile
            outDir.deleteRecursively()
            outDir.mkdirs()
            val plugin = toolsOut.get().file("protoc-gen-doc$exe").asFile.absolutePath.replace(File.separatorChar, '/')
            val out = outDir.absolutePath.replace(File.separatorChar, '/')
            // A file, not an argument: quoting a JSON argument is not portable to Windows.
            val template = docsBuild.get().file("tmp/buf.gen.${api.id}.json").asFile
            template.parentFile.mkdirs()
            template.writeText(
                "{\"version\":\"v2\",\"clean\":false,\"plugins\":[" +
                    "{\"local\":\"$plugin\",\"out\":\"$out\",\"opt\":[\"markdown,${api.id}.md\"]}," +
                    "{\"local\":\"$plugin\",\"out\":\"$out\",\"opt\":[\"json,${api.id}.json\"]}]}",
            )
            commandLine(buf.get(), "generate", "--path", "src/main/proto/${api.path}", "--template", template.absolutePath)
        }
        // The schema itself travels with its reference, so a reader (or an agent) has the source of truth beside it.
        doLast {
            protoRoot.dir(api.path).asFile.listFiles { f -> f.extension == "proto" }!!.sortedBy { it.name }
                .forEach { it.copyTo(apiOut.get().asFile.resolve(it.name), overwrite = true) }
        }
    }
}

// ---------------------------------------------------------------------------------------------------------
// The site
// ---------------------------------------------------------------------------------------------------------

val venv = docsBuild.map { it.dir("venv") }
// A CPython 3.9 or later with binary wheels. The first command on the PATH is often the wrong one (MSYS2 and MinGW ship a
// Python that has no wheels for the pinned packages, and the Microsoft Store alias is not a Python at all), so the
// candidates are probed in turn rather than trusting the name: an explicit -Pkestrel.docs.python, then the Windows
// launcher, then the usual names, then the interpreter uv would use. The first one that passes the probe is used.
val pythonProbe = "import sys,sysconfig; print(sys.version_info >= (3, 9) and not sysconfig.get_platform().startswith('mingw'))"

fun runQuietly(command: List<String>): String? = try {
    val result = providers.exec {
        commandLine(command)
        isIgnoreExitValue = true
    }
    if (result.result.get().exitValue == 0) result.standardOutput.asText.get().trim() else null
} catch (e: Exception) {
    null
}

fun usablePython(command: List<String>): Boolean = runQuietly(command + listOf("-c", pythonProbe)) == "True"

/** The candidates, most specific first; each is a command line to which "-c ..." or "-m venv ..." can be appended. */
fun pythonCandidates(): List<List<String>> {
    val explicit = providers.gradleProperty("kestrel.docs.python").orNull
    if (explicit != null) {
        return listOf(listOf(explicit))
    }
    val found = mutableListOf<List<String>>()
    if (isWindows) {
        found += listOf("py", "-3")
    }
    found += listOf("python3")
    found += listOf("python")
    // uv prints the path of an interpreter it manages (`uv python install 3.11` puts one there).
    runQuietly(listOf("uv", "python", "find", "--no-project", ">=3.9"))?.lines()?.firstOrNull { it.isNotBlank() }?.let { found += listOf(it.trim()) }
    return found
}

fun resolvePython(): List<String> {
    val candidates = pythonCandidates()
    return candidates.firstOrNull { usablePython(it) }
        ?: throw GradleException(
            "kestrel-docs: no usable Python. It needs CPython 3.9 or later with binary wheels (an MSYS2/MinGW Python has none " +
                "for the pinned packages, and the Microsoft Store alias is not one). Tried: " +
                candidates.joinToString("; ") { it.joinToString(" ") } + ". " +
                "Install one (python.org, or `uv python install 3.11`) and either put it first on the PATH or pass " +
                "-Pkestrel.docs.python=<path to python> (put the property in ~/.gradle/gradle.properties to keep it).",
        )
}

fun venvExecutable(name: String): String {
    val base = venv.get().asFile
    val candidates = listOf(base.resolve("Scripts/$name.exe"), base.resolve("Scripts/$name"), base.resolve("bin/$name"))
    return (candidates.firstOrNull { it.exists() } ?: candidates.last()).absolutePath
}

val docsVenv by tasks.registering(Exec::class) {
    group = "documentation"
    description = "Creates build/docs/venv with a CPython that has binary wheels."
    inputs.property("python", providers.gradleProperty("kestrel.docs.python").orElse("(discovered)"))
    // The outputs live INSIDE the environment: deleting it makes this task, and the installation after it, run again.
    outputs.file(venv.map { it.file("pyvenv.cfg") })
    doFirst {
        val python = resolvePython()
        venv.get().asFile.deleteRecursively()
        commandLine(python + listOf("-m", "venv", venv.get().asFile.absolutePath))
    }
}

val docsPython by tasks.registering(Exec::class) {
    group = "documentation"
    description = "Installs the hash-pinned MkDocs toolchain (requirements.txt) into build/docs/venv."
    dependsOn(docsVenv)
    val requirements = layout.projectDirectory.file("requirements.txt")
    inputs.file(requirements)
    val marker = venv.map { it.file(".kestrel-requirements-installed") }
    outputs.file(marker)
    doFirst {
        commandLine(
            venvExecutable("python"), "-m", "pip", "install", "--disable-pip-version-check", "--no-input",
            "--require-hashes", "--only-binary", ":all:", "-r", requirements.asFile.absolutePath,
        )
    }
    doLast { marker.get().asFile.writeText("installed from requirements.txt\n") }
}

// The canonical sources the guide shows code from (#267): staged verbatim, so the extracted samples are the files CI runs.
val snippetSourcesList = layout.projectDirectory.file("snippet-sources.txt")
fun snippetSources(): List<String> =
    snippetSourcesList.asFile.readLines().map { it.trim() }.filter { it.isNotEmpty() && !it.startsWith("#") }

// Inventory generators execute the canonical declarations, without provisioning a backend or parsing source text.
val inventoryTool = layout.projectDirectory.dir("inventory")
val inventoryClasses = docsBuild.map { it.dir("inventory-classes") }
val kfakeIds = docsBuild.map { it.file("kfake-capabilities.txt") }
val inventoryOutput = generated.map { it.dir("inventory") }
val kfakeModule = repoRoot.dir("kestrel-backends/kfake")
val generateKfakeCapabilityIds by tasks.registering(Exec::class) {
    group = "documentation"
    workingDir(kfakeModule.asFile)
    inputs.file(inventoryTool.file("capabilities.go"))
    inputs.files(kfakeModule.file("go.mod"), kfakeModule.file("go.sum"))
    inputs.dir(kfakeModule.dir("adapter/capability"))
    outputs.file(kfakeIds)
    commandLine("go", "run", inventoryTool.file("capabilities.go").asFile.absolutePath)
    val captured = ByteArrayOutputStream()
    standardOutput = captured
    doFirst { captured.reset() }
    doLast {
        val output = kfakeIds.get().asFile
        output.parentFile.mkdirs()
        output.writeBytes(captured.toByteArray())
    }
}
val compileInventory by tasks.registering(JavaCompile::class) {
    group = "documentation"
    source(repoRoot.dir("kestrel-domain/src/main/java"))
    source(repoRoot.file("kestrel-backends/kafka-real/src/main/java/studio/goodlabs/kafka/kestrel/backends/kafka/RealKafkaCapabilities.java"))
    source(inventoryTool.file("GenerateInventory.java"))
    classpath = files()
    destinationDirectory.set(inventoryClasses)
    javaCompiler.set(javaToolchains.compilerFor { languageVersion.set(JavaLanguageVersion.of(javaRelease)) })
    options.release.set(javaRelease)
    options.encoding = "UTF-8"
}
val generateInventory by tasks.registering(JavaExec::class) {
    group = "documentation"
    dependsOn(compileInventory, generateKfakeCapabilityIds)
    classpath = files(inventoryClasses)
    mainClass.set("studio.goodlabs.kafka.kestrel.backends.kafka.GenerateInventory")
    javaLauncher.set(javaToolchains.launcherFor { languageVersion.set(JavaLanguageVersion.of(javaRelease)) })
    inputs.file(kfakeIds)
    outputs.dir(inventoryOutput)
    doFirst { args(kfakeIds.get().asFile.absolutePath, inventoryOutput.get().asFile.absolutePath) }
}

val docsStage by tasks.registering(Sync::class) {
    group = "documentation"
    description = "Assembles the MkDocs source tree: the repository's own docs and the generated references."
    // The authoritative documents are used where they are (docs/), never copied into the repository twice.
    from(repoRoot.dir("docs"))
    from(generated.map { it.dir("proto") }) { into("generated/proto") }
    from(inventoryOutput) { into("generated/inventory") }
    javadocTasks.forEach { task ->
        from(task.map { it.destinationDir!! }) { into("generated/java/${task.name.removePrefix("javadoc-")}") }
    }
    from(docsBuild.map { it.file("reports/javadoc-gaps.txt") }) { into("generated") }
    from(repoRoot.asFile) {
        include(snippetSources())
        into("snippets-src")
        includeEmptyDirs = false
    }
    inputs.file(snippetSourcesList)
    doFirst {
        val missing = snippetSources().filter { !repoRoot.asFile.resolve(it).isFile }
        if (missing.isNotEmpty()) {
            throw GradleException("kestrel-docs: snippet-sources.txt lists files that do not exist: $missing")
        }
    }
    dependsOn(protoGenerationTasks, javadocGaps, generateInventory)
    dependsOn(javadocTasks)
    into(stageDir)
}

val docsTest by tasks.registering(Exec::class) {
    group = "documentation"
    description = "Regression tests of the documentation checks themselves (snippet extraction, link validation)."
    dependsOn(docsPython)
    val scripts = layout.projectDirectory.dir("scripts")
    inputs.dir(scripts)
    inputs.file(layout.projectDirectory.file("mkdocs.yml"))
    outputs.upToDateWhen { false }
    workingDir = scripts.asFile
    environment("PYTHONDONTWRITEBYTECODE", "1")
    doFirst {
        commandLine(venvExecutable("python"), "-I", "-m", "unittest", "discover", "-s", "tests", "-t", ".", "-v")
    }
}

val docsSnippets by tasks.registering(Exec::class) {
    group = "documentation"
    description = "Fails on a missing, duplicated or malformed snippet region, an include that resolves to nothing, or code written in a page."
    dependsOn(docsPython, docsStage)
    inputs.dir(stageDir)
    inputs.file(layout.projectDirectory.file("scripts/check_snippets.py"))
    outputs.upToDateWhen { false }
    doFirst {
        commandLine(
            venvExecutable("python"), "-I", layout.projectDirectory.file("scripts/check_snippets.py").asFile.absolutePath,
            stageDir.get().asFile.absolutePath,
        )
    }
}

val docsCatalogueIndex by tasks.registering(Exec::class) {
    group = "documentation"
    description = "Fails when the generated scenario catalogue's index, anchors or statement of what a listing does not establish drift."
    dependsOn(docsPython, docsStage)
    inputs.dir(stageDir.map { it.dir("generated/inventory") })
    inputs.file(layout.projectDirectory.file("scripts/check_catalogue_index.py"))
    outputs.upToDateWhen { false }
    doFirst {
        commandLine(
            venvExecutable("python"), "-I", layout.projectDirectory.file("scripts/check_catalogue_index.py").asFile.absolutePath,
            stageDir.get().asFile.absolutePath,
        )
    }
}

val docsSite by tasks.registering(Exec::class) {
    group = "documentation"
    description = "mkdocs build --strict over the staged tree into build/docs/site."
    dependsOn(docsPython, docsStage, docsSnippets, docsCatalogueIndex)
    inputs.dir(stageDir)
    inputs.file(layout.projectDirectory.file("mkdocs.yml"))
    inputs.dir(layout.projectDirectory.dir("hooks"))
    inputs.dir(layout.projectDirectory.dir("overrides"))
    inputs.property("siteUrl", docsSiteUrl)
    inputs.property("version", docsVersion)
    inputs.property("revision", docsRevision)
    outputs.dir(siteDir)
    workingDir = layout.projectDirectory.asFile
    // The hook reads the repository to resolve links to source files. No build date is displayed in the UI.
    environment("KESTREL_REPO_ROOT", repoRoot.asFile.absolutePath)
    environment("PYTHONHASHSEED", "0")
    environment("PYTHONDONTWRITEBYTECODE", "1")
    doFirst {
        val url = docsSiteUrl.get()
        if (url.isNotEmpty()) {
            val uri = URI(url)
            require(uri.scheme == "https" && uri.host != null && uri.rawUserInfo == null &&
                    uri.rawQuery == null && uri.rawFragment == null && url.endsWith("/")) {
                "kestrel.docs.siteUrl must be an absolute HTTPS site URL ending in /"
            }
        }
        val revision = docsRevision.get()
        require(revision.isEmpty() || Regex("[0-9a-f]{40}").matches(revision)) {
            "kestrel.docs.revision must be a full lowercase commit SHA"
        }
        environment("KESTREL_DOCS_SITE_URL", url)
        environment("KESTREL_DOCS_VERSION", docsVersion.get())
        environment("KESTREL_DOCS_REVISION", revision)
        environment("KESTREL_DOCS_OFFLINE", url.isEmpty().toString())
        siteDir.get().asFile.deleteRecursively()
        commandLine(venvExecutable("mkdocs"), "build", "--strict", "--quiet", "--config-file", "mkdocs.yml")
    }
}

val docsVerify by tasks.registering(Exec::class) {
    group = "documentation"
    description = "Checks the built site: entry points, every local link and resource, the machine-readable references."
    dependsOn(docsSite)
    inputs.dir(siteDir)
    inputs.file(layout.projectDirectory.file("scripts/verify_site.py"))
    inputs.property("siteUrl", docsSiteUrl)
    outputs.upToDateWhen { false }
    doFirst {
        commandLine(
            venvExecutable("python"), layout.projectDirectory.file("scripts/verify_site.py").asFile.absolutePath,
            siteDir.get().asFile.absolutePath, "--site-url", docsSiteUrl.get(),
        )
    }
}

val docsManifest by tasks.registering(Exec::class) {
    group = "documentation"
    description = "Writes build/docs/site-manifest.txt (SHA-256 of every file of the site) to compare two builds."
    dependsOn(docsVerify)
    inputs.dir(siteDir)
    val manifest = docsBuild.map { it.file("site-manifest.txt") }
    outputs.file(manifest)
    doFirst {
        commandLine(
            venvExecutable("python"), layout.projectDirectory.file("scripts/manifest.py").asFile.absolutePath,
            siteDir.get().asFile.absolutePath, manifest.get().asFile.absolutePath,
        )
    }
}

tasks.register("docs") {
    group = "documentation"
    description = "THE documentation build: lint and check the schemas, generate Javadoc and the protobuf reference, build and verify the site."
    dependsOn(protoLint, protoBreaking, docsTest, docsVerify, docsManifest)
    doLast {
        logger.lifecycle("kestrel-docs: site at ${siteDir.get().asFile}/index.html; preview with ./gradlew docsPreview")
    }
}

tasks.register<Exec>("docsPreview") {
    group = "documentation"
    description = "Serves the built site on http://127.0.0.1:8000 (no hosting involved); stop with Ctrl+C."
    dependsOn(docsVerify)
    doFirst {
        commandLine(
            venvExecutable("python"), "-m", "http.server", providers.gradleProperty("kestrel.docs.port").orElse("8000").get(),
            "--bind", "127.0.0.1", "--directory", siteDir.get().asFile.absolutePath,
        )
    }
}
