// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0

// Shared conventions for every leaf module. Container directories
// (kestrel-adapters, kestrel-backends, kestrel-tests) get no Java plugin.

plugins {
    alias(libs.plugins.spotless)
}

val javaRelease = providers.gradleProperty("kestrel.javaRelease").get().toInt()
val catalog = extensions.getByType<VersionCatalogsExtension>().named("libs")

// The one place the version is decided (ADR-0008). version.txt holds the last released version and only Release Please edits it, so a
// development build is <that version>-SNAPSHOT with no bump or reset commit. -Pkestrel.release (or =true; =false is a development build) builds exactly that version (the release
// workflow, at the release commit); -Pkestrel.version=<version> overrides both (a pin, or a consumer build given the staged version).
// Every Java artifact, the scenario catalog and the Go sidecar (stamped into the executable) take it from here, so they cannot disagree.
val releasedVersion = file("version.txt").readText().trim()
val kestrelVersion = providers.gradleProperty("kestrel.version").orNull
    ?: if (providers.gradleProperty("kestrel.release").map { it != "false" }.getOrElse(false)) releasedVersion else "$releasedVersion-SNAPSHOT"

allprojects {
    group = "studio.goodlabs.kafka.kestrel"
    version = kestrelVersion

    repositories {
        mavenCentral()
    }
}

subprojects {
    if (childProjects.isNotEmpty()) return@subprojects
    // The kfake backend is a Go module; its build file only drives Go and protoc.
    if (path == ":kestrel-backends:kfake") return@subprojects
    // The documentation build drives Javadoc, Buf and MkDocs over the other modules; it has no Java sources.
    if (path == ":kestrel-docs") return@subprojects
    // The sidecar distribution packages native executables; it has no Java sources.
    if (path == ":kestrel-dist:kestrel-backend-kfake-sidecar") return@subprojects

    apply(plugin = "java-library")

    extensions.configure<JavaPluginExtension> {
        toolchain {
            languageVersion.set(JavaLanguageVersion.of(javaRelease))
        }
    }

    tasks.withType<JavaCompile>().configureEach {
        options.encoding = "UTF-8"
        options.release.set(javaRelease)
        // Warnings are errors on purpose: new lint categories in a newer JDK should
        // be handled deliberately, so lint is pinned to an explicit list rather than "all".
        options.compilerArgs.addAll(
            listOf(
                "-Xlint:cast,deprecation,divzero,empty,fallthrough,finally,overrides," +
                    "rawtypes,removal,serial,static,try,unchecked,varargs",
                "-Werror",
            ),
        )
    }

    tasks.withType<Test>().configureEach {
        useJUnitPlatform()
        // A failure in CI shows its message and cause, not only the exception type and line: an
        // assertion that fails once in a while is worthless to diagnose without what it asserted.
        testLogging {
            events("failed")
            exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
            showCauses = true
            showStackTraces = false
        }
    }

    dependencies {
        "testImplementation"(platform(catalog.findLibrary("junit-bom").get()))
        "testImplementation"(catalog.findLibrary("junit-jupiter").get())
        "testImplementation"(catalog.findLibrary("assertj-core").get())
        "testRuntimeOnly"(catalog.findLibrary("junit-platform-launcher").get())
    }
}

// Source license headers (ADR-0020). Spotless enforces the two-line SPDX header only; it is not a formatter here.
// The canonical text is gradle/license-header/header.txt, rendered with each language's comment prefix. Targets are the
// files git tracks (so agent worktrees and build output are never touched; stage a new file for spotlessApply/Check to see
// it). Excluded on purpose: the vendored BSD-3 kfake (keeps its own notices), generated *.pb.go (regenerated from
// remote.proto, which carries the header), gradlew*, and zero-length files (there is nothing to place a header before).
val licenseHeaderLines = file("gradle/license-header/header.txt").readLines().filter { it.isNotBlank() }
val trackedFiles: List<File> = providers.exec {
    commandLine("git", "ls-files", "-z")
    workingDir = rootDir
}.standardOutput.asText.get().split(Char(0)).filter { it.isNotEmpty() }.map { rootDir.resolve(it) }
    .filter { it.isFile && it.length() > 0 }
    // Exclusions are decided on the path inside the repository, never on where the repository is checked out.
    .filter { val rel = "/" + it.relativeTo(rootDir).invariantSeparatorsPath; !rel.contains("/third_party/") && !rel.endsWith(".pb.go") }

fun tracked(vararg extensions: String): List<File> = trackedFiles.filter { f -> extensions.any { f.name.endsWith(it) } }

// Spotless replaces what precedes the delimiter, so the delimiter is the first line that is neither one of KESTREL's two
// canonical header lines nor a line of someone else's: any other leading line, including another SPDX notice, is content and
// is kept below the header. Lines matching skipLines (a shebang, a Python encoding declaration) stay above it, as the
// interpreter requires. A file with nothing after its header has no delimiter and fails explicitly rather than being edited.
// PEP 263: an encoding declaration only counts on line 1, or on line 2 behind a shebang. skipLines keeps those in place; a
// declaration on line 2 behind an ordinary comment cannot be kept in place by it, so the file is refused, not displaced.
// (A Spotless custom step cannot be fingerprinted by Gradle, hence a task the Python header tasks depend on.)
val pythonEncoding = Regex("^[ \t\u000c]*#.*?coding[:=][ \t]*[-_.a-zA-Z0-9]+")
val refuseDisplacedPythonEncoding by tasks.registering {
    val python = tracked(".py")
    doLast {
        val displaced = python.filter { f ->
            val head = f.useLines { it.take(2).toList() }
            head.size == 2 && pythonEncoding.containsMatchIn(head[1]) && !head[0].startsWith("#!") && !pythonEncoding.containsMatchIn(head[0])
        }.map { it.relativeTo(rootDir).invariantSeparatorsPath }
        check(displaced.isEmpty()) {
            "An encoding declaration on line 2 follows an ordinary comment in $displaced; a license header would move it below " +
                "line 2, where Python ignores it. Put the declaration on line 1, or on line 2 behind a shebang."
        }
    }
}
tasks.configureEach { if (name.startsWith("spotlessPythonHeader")) dependsOn(refuseDisplacedPythonEncoding) }

fun headerFormat(name: String, prefix: String, files: List<File>, skipLines: String? = null) {
    spotless {
        format(name) {
            target(files)
            val lines = licenseHeaderLines.map { "$prefix $it" }
            val canonical = lines.joinToString("|") { "(?:" + Regex.escape(it) + "\$)" }
            val config = licenseHeader(lines.joinToString("\n", postfix = "\n\n"), "^(?!$canonical).")
            if (skipLines != null) config.skipLinesMatching(skipLines)
            lineEndings = com.diffplug.spotless.LineEnding.UNIX
        }
    }
}

headerFormat("javaHeader", "//", tracked(".java"))
headerFormat("kotlinScriptHeader", "//", tracked(".kts"))
headerFormat("goHeader", "//", tracked(".go"))
headerFormat("protoHeader", "//", tracked(".proto"))
headerFormat("shellHeader", "#", tracked(".sh"), skipLines = "^#!.*")
headerFormat("yamlHeader", "#", tracked(".yml", ".yaml"))
headerFormat("pythonHeader", "#", tracked(".py"), skipLines = "^(#!.*|#.*coding[:=].*)\$")
