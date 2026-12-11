// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// Shared conventions for every leaf module. Container directories
// (kestrel-adapters, kestrel-backends, kestrel-tests) get no Java plugin.

plugins {
    alias(libs.plugins.spotless)
}

val javaRelease = providers.gradleProperty("kestrel.javaRelease").get().toInt()
val catalog = extensions.getByType<VersionCatalogsExtension>().named("libs")

// The one place the version is decided (ADR-0008). version.txt holds the reserved candidate after a release PR merge, and the last
// published version once that candidate is published; only Release Please edits it, so a development build is <that version>-SNAPSHOT
// with no bump or reset commit. -Pkestrel.release (or =true; =false is a development build) builds exactly that version (the release
// workflow, at the release commit); -Pkestrel.version=<version> overrides both (a pin, or a consumer build given the staged version).
// Every Java artifact, the scenario catalog and the Go sidecar (stamped into the executable) take it from here, so they cannot disagree.
val releasedVersion = file("version.txt").readText().trim()
val kestrelVersion = providers.gradleProperty("kestrel.version").orNull
    ?: if (providers.gradleProperty("kestrel.release").map { it != "false" }.getOrElse(false)) releasedVersion else "$releasedVersion-SNAPSHOT"

// Mandatory fresh verification: -Pkestrel.verify.fresh runs the tests and the Go checks whatever was recorded or cached before
// (Java tests, Go vet and race tests, the remote suite). Release and CI verification ask for it.
val verifyFresh = providers.gradleProperty("kestrel.verify.fresh").map { it != "false" }.getOrElse(false)

// The Kafka client line the build compiles and tests against. The catalog's kafka-clients (3.9.x) is the baseline and stays the
// default, so a 3.x build is unchanged; -Pkestrel.kafkaClients=<version> (for example 4.4.0) moves every module, and the consumer
// acceptance build acceptConsumer starts, to that release instead. Both lines are supported: the code that touches kafka-clients
// internals compiles against either, and a 4.x run is a second build, never a substitute for the 3.x one.
val kafkaClientsOverride = providers.gradleProperty("kestrel.kafkaClients").orNull?.trim()?.takeIf { it.isNotEmpty() }
val kafkaClientsVersion = kafkaClientsOverride ?: catalog.findVersion("kafka-clients").get().requiredVersion
val kafkaClientsMajor = kafkaClientsVersion.substringBefore('.').toInt()

allprojects {
    group = "studio.goodlabs.kafka.kestrel"
    version = kestrelVersion

    repositories {
        mavenCentral()
    }

    if (kafkaClientsOverride != null) {
        configurations.configureEach {
            resolutionStrategy.eachDependency {
                if (requested.group == "org.apache.kafka" && requested.name == "kafka-clients") {
                    useVersion(kafkaClientsOverride)
                    because("-Pkestrel.kafkaClients selects the Kafka client line under test")
                }
            }
        }
    }
}

extra["kafkaClientsVersion"] = kafkaClientsVersion

// Where kafka-clients keeps its record classes (MemoryRecords, RecordBatch, SimpleRecord): org.apache.kafka.common.record before
// 4.3, org.apache.kafka.common.record.internal from 4.3. Production code reads records without naming them (the kafka backend's
// KafkaClientsCompat); test fixtures that build records do name them, so a module that needs one adds the variant of
// kestrel-tests/kafka-records-fixture for the line under test to its test sources (kafkaRecordsFixture below).
val kafkaRecordsLayout = run {
    val (major, minor) = kafkaClientsVersion.split('.').let { it[0].toInt() to it[1].takeWhile(Char::isDigit).toInt() }
    if (major > 4 || major == 4 && minor >= 3) "internal" else "public"
}
// The fixture's sources: what is the same on every line (common) and the record-class variant of the line under test.
extra["kafkaRecordsFixture"] = listOf(
    file("kestrel-tests/kafka-records-fixture/common/java"),
    file("kestrel-tests/kafka-records-fixture/$kafkaRecordsLayout/java"),
)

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

    // From the 4.x client line kafka-clients deprecates calls whose replacements 3.x does not have (KafkaConsumer.close(Duration)
    // for close(CloseOptions), ConsumerGroupMetadata(String)). Tests make those calls so that one source runs on both lines; on a
    // 4.x line their deprecation and removal warnings are not errors for test sources. Production code stays strict on every line
    // and keeps each such call behind a narrow @SuppressWarnings.
    // A test that holds the client line to the one the build selected reads it here; without the property nothing is set.
    if (kafkaClientsOverride != null) {
        tasks.withType<Test>().configureEach { systemProperty("kestrel.kafkaClients", kafkaClientsOverride) }
    }

    if (kafkaClientsMajor >= 4) {
        tasks.named<JavaCompile>("compileTestJava") {
            // Removed from the list, not only disabled after it: javac lets an explicit -Xlint:deprecation win over
            // -Xlint:-deprecation. Removal is on by default even when not listed, so it is also disabled explicitly.
            options.compilerArgs = (options.compilerArgs.map { arg ->
                if (!arg.startsWith("-Xlint:")) arg
                else "-Xlint:" + arg.removePrefix("-Xlint:").split(',').filter { it != "deprecation" && it != "removal" }.joinToString(",")
            } + "-Xlint:-removal").toMutableList()
        }
    }

    tasks.withType<Test>().configureEach {
        useJUnitPlatform()
        // -Pkestrel.verify.fresh is the mandatory fresh verification (see the verification lifecycle below): a recorded or cached
        // result is not reused, every test runs.
        if (verifyFresh) {
            outputs.upToDateWhen { false }
            outputs.doNotCacheIf("fresh verification was asked for (-Pkestrel.verify.fresh)") { true }
        }
        // A failure in CI shows its message and cause, not only the exception type and line: an
        // assertion that fails once in a while is worthless to diagnose without what it asserted.
        testLogging {
            events("failed")
            exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
            showCauses = true
            showStackTraces = true
        }
    }

    dependencies {
        "testImplementation"(platform(catalog.findLibrary("junit-bom").get()))
        "testImplementation"(catalog.findLibrary("junit-jupiter").get())
        "testImplementation"(catalog.findLibrary("assertj-core").get())
        "testRuntimeOnly"(catalog.findLibrary("junit-platform-launcher").get())
    }
}

// Source license headers (ADR-0020). Spotless is used only to keep one managed block in every first-party source file: it is
// not a formatter here. The block's content is the lines of gradle/license-header/header.txt; the build renders it with each
// language's comment prefix. Targets are the files git tracks (so agent worktrees and build output are never touched; stage a
// new file for spotlessApply/Check to see it). Excluded on purpose: the vendored BSD-3 kfake (keeps its own notices),
// generated *.pb.go (regenerated from remote.proto, which carries the block), gradlew*, and zero-length files (there is
// nothing to place a header before).
val licenseHeaderLines = file("gradle/license-header/header.txt").readLines().filter { it.isNotBlank() }
val trackedFiles: List<File> = providers.exec {
    commandLine("git", "ls-files", "-z")
    workingDir = rootDir
}.standardOutput.asText.get().split(Char(0)).filter { it.isNotEmpty() }.map { rootDir.resolve(it) }
    .filter { it.isFile && it.length() > 0 }
    // Exclusions are decided on the path inside the repository, never on where the repository is checked out.
    .filter { val rel = "/" + it.relativeTo(rootDir).invariantSeparatorsPath; !rel.contains("/third_party/") && !rel.endsWith(".pb.go") }

fun tracked(vararg extensions: String): List<File> = trackedFiles.filter { f -> extensions.any { f.name.endsWith(it) } }

// Kept in an object so the Spotless step built below captures nothing of this script and Gradle can fingerprint it.
object LicenseHeader {
    // The managed block: an opening marker line, the content lines, a closing marker line, each behind the language's comment
    // prefix and both markers padded with dashes to one width (at least 63, more if a content line is longer).
    private fun licenseBlock(prefix: String, header: List<String>): List<String> {
        val body = header.map { "$prefix $it" }
        return framed(prefix, body)
    }

    private const val COPYRIGHT = "SPDX-FileCopyrightText:"

    // An additional copyright holder (ADR-0020 amendment): `SPDX-FileCopyrightText: <year or years> <holder>`, as the SPDX tag defines it
    // for a person or organisation that contributed to the file. Anything else in the block that the template does not have is not one
    // and is replaced, as before.
    private val holder = Regex("^" + Regex.escape(COPYRIGHT) + " (?:\\(c\\) )?\\d{4}(?:-\\d{4})?(?:, ?\\d{4}(?:-\\d{4})?)* +\\S.*$")

    // The block's lines for a file: the template's, with the additional holders found in the file's existing block kept, in their order,
    // right after the template's own copyright lines. The template's copyright line (GoodLabs Studio) and the Apache-2.0 identifier are
    // always there, whatever the file held.
    private fun withHolders(prefix: String, header: List<String>, existing: List<String>): List<String> {
        val extras = existing.map { it.removePrefix(prefix).trimStart() }.filter { it !in header && holder.matches(it) }.distinct()
        if (extras.isEmpty()) return licenseBlock(prefix, header)
        val at = header.indexOfLast { it.startsWith(COPYRIGHT) }.let { if (it >= 0) it + 1 else header.indexOfFirst { l -> l.startsWith("SPDX-License-Identifier:") }.coerceAtLeast(0) }
        return licenseBlock(prefix, header.take(at) + extras + header.drop(at))
    }

    private fun framed(prefix: String, body: List<String>): List<String> {
        val width = maxOf(63, body.maxOf { it.length + 1 })
        fun marker(title: String) = "$prefix -- $title ".padEnd(width, '-')
        return listOf(marker("LICENSE HEADER")) + body + listOf(marker("END LICENSE HEADER"))
    }

    // Insert the block, or replace the existing one in its entirety, keeping everything outside it as it is. The markers are
    // recognized by anchored patterns, whatever the number of dashes and whatever lies between them. The block belongs at the
    // top, below any leading line matching skipLines (a shebang, a Python encoding declaration), which the interpreter requires
    // first. A file with two blocks, an unpaired marker, a closing marker before the opening one, a block anywhere else (a text
    // block or fixture that merely contains the marker lines) or a line inside the block without the comment prefix is refused,
    // never repaired, so no source outside a genuine header is ever rewritten.
    fun withLicenseBlock(raw: String, prefix: String, skipLines: Regex?, header: List<String>): String {
        val open = Regex("^" + Regex.escape("$prefix -- LICENSE HEADER ") + "-+$")
        val close = Regex("^" + Regex.escape("$prefix -- END LICENSE HEADER ") + "-+$")
        val lines = raw.split('\n')
        val opens = lines.indices.filter { open.matches(lines[it]) }
        val closes = lines.indices.filter { close.matches(lines[it]) }
        require(opens.size <= 1 && closes.size <= 1) {
            "more than one license header block (opening markers at lines ${opens.map { it + 1 }}, closing at ${closes.map { it + 1 }})"
        }
        require(opens.size == closes.size) { "an unpaired license header marker (${opens.size} opening, ${closes.size} closing)" }
        val block = if (opens.size == 1 && opens[0] < closes[0]) withHolders(prefix, header, lines.subList(opens[0] + 1, closes[0])) else licenseBlock(prefix, header)
        val skipped = lines.takeWhile { skipLines?.containsMatchIn(it) == true }.size
        if (opens.isEmpty()) {
            val rest = lines.drop(skipped)
            val gap = if (rest.firstOrNull() == "") emptyList() else listOf("")
            return (lines.take(skipped) + block + gap + rest).joinToString("\n")
        }
        require(opens[0] < closes[0]) { "the closing license header marker (line ${closes[0] + 1}) comes before the opening one (line ${opens[0] + 1})" }
        require(opens[0] == skipped) {
            "the license header block starts at line ${opens[0] + 1}, not at the top of the file (line ${skipped + 1}); " +
                "move it there, or remove the marker lines if they are not a header"
        }
        val unprefixed = (opens[0] + 1 until closes[0]).filter { lines[it] != prefix && !lines[it].startsWith("$prefix ") }
        require(unprefixed.isEmpty()) { "lines ${unprefixed.map { it + 1 }} inside the license header block do not start with \"$prefix\"" }
        return (lines.take(opens[0]) + block + lines.drop(closes[0] + 1)).joinToString("\n")
    }
}

// PEP 263: an encoding declaration only counts on line 1, or on line 2 behind a shebang. skipLines keeps those in place; a
// declaration on line 2 behind an ordinary comment cannot be kept in place by it, so the file is refused, not displaced. The one
// pattern serves both the guard and the skip, so they cannot disagree about what a declaration is (leading blanks included).
// (Spotless's custom step cannot be fingerprinted by Gradle, hence a task the Python header tasks depend on.)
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

// The step's state is the prefix, the skip pattern and the template lines, so Gradle's up-to-date check sees a change to
// header.txt and every file is reconsidered at once.
fun headerFormat(name: String, prefix: String, files: List<File>, skipLines: String? = null) {
    spotless {
        format(name) {
            target(files)
            val state = ArrayList<String>(listOf(prefix, skipLines ?: "") + licenseHeaderLines)
            addStep(com.diffplug.spotless.FormatterStep.create("licenseHeaderBlock", state) { st ->
                val skip = st[1].takeIf { it.isNotEmpty() }?.let { Regex(it) }
                com.diffplug.spotless.FormatterFunc { raw -> LicenseHeader.withLicenseBlock(raw, st[0], skip, st.drop(2)) }
            })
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
headerFormat("pythonHeader", "#", tracked(".py"), skipLines = "^#!.*|" + pythonEncoding.pattern)

// The header policy on fixtures (ADR-0020, amendment): the Apache-2.0 identifier and the GoodLabs Studio copyright line are mandatory, and the
// copyright lines of other contributors are permitted and kept. A file that already has them is not rewritten; one missing the mandatory
// lines gets them without losing the contributor's; a malformed extra line is not mistaken for a holder.
val verifyLicenseHeaderPolicy by tasks.registering {
    description = "Proves a file with an additional contributor copyright line passes the header check unchanged, and the mandatory lines are still enforced."
    group = "verification"
    val template = licenseHeaderLines
    doLast {
        val problems = mutableListOf<String>()
        fun block(prefix: String, vararg lines: String) =
            listOf("$prefix -- LICENSE HEADER ".padEnd(63, '-')) + lines.map { "$prefix $it" } +
                listOf("$prefix -- END LICENSE HEADER ".padEnd(63, '-'))
        fun apply(raw: String, prefix: String = "//") = LicenseHeader.withLicenseBlock(raw, prefix, null, template)
        val holderLine = "SPDX-FileCopyrightText: 2027 Ada Lovelace"
        val second = "SPDX-FileCopyrightText: 2026-2027 Example Contributor Ltd"
        val code = "\npackage p;\n"

        for (prefix in listOf("//", "#")) {
            val withHolder = (block(prefix, template.first(), holderLine, second, *template.drop(1).toTypedArray())).joinToString("\n") + code
            if (apply(withHolder, prefix) != withHolder) problems += "a file with extra contributor copyright lines ($prefix) was rewritten"
            val canonical = (block(prefix, *template.toTypedArray())).joinToString("\n") + code
            if (apply(canonical, prefix) != canonical) problems += "a canonical file ($prefix) was rewritten"
            val plain = apply(code.trimStart(), prefix)
            if (plain != (block(prefix, *template.toTypedArray()).joinToString("\n") + "\n\n" + code.trimStart())) problems += "a file with no header did not get exactly the template ($prefix)"
        }

        // The mandatory lines come back when the file dropped or changed them, with the contributor's line preserved.
        val noDefault = block("//", holderLine, template.last()).joinToString("\n") + code
        val repaired = apply(noDefault).lines()
        if (repaired.none { it == "// ${template.first()}" }) problems += "the GoodLabs Studio default holder was not restored"
        if (repaired.none { it == "// $holderLine" }) problems += "the contributor's copyright line was lost when the default holder was restored"
        val wrongLicense = block("//", template.first(), holderLine, "SPDX-License-Identifier: GPL-3.0-only").joinToString("\n") + code
        val fixed = apply(wrongLicense).lines()
        if (fixed.any { it.contains("GPL-3.0") }) problems += "a file claiming another licence kept it"
        if (fixed.none { it == "// ${template.last()}" }) problems += "the Apache-2.0 identifier is not mandatory"
        if (fixed.none { it == "// $holderLine" }) problems += "the contributor's line was lost when the licence identifier was corrected"
        val malformed = block("//", template.first(), "SPDX-FileCopyrightText: someone", template.last()).joinToString("\n") + code
        if (apply(malformed).contains("someone")) problems += "a copyright line without a year was kept as if it named a holder"
        val twice = apply(withHolderBlock(template, holderLine, second))
        if (apply(twice) != twice) problems += "the header is not stable under a second pass"
        if (problems.isNotEmpty()) throw GradleException("the license header policy is wrong:\n  - " + problems.joinToString("\n  - "))
    }
}
fun withHolderBlock(template: List<String>, vararg holders: String): String =
    (listOf("// -- LICENSE HEADER ------------------------------------------") + (listOf(template.first()) + holders + template.drop(1)).map { "// $it" } +
        listOf("// -- END LICENSE HEADER --------------------------------------")).joinToString("\n") + "\npackage p;\n"
tasks.named("spotlessCheck") { dependsOn(verifyLicenseHeaderPolicy) }

// --- Verification lifecycle ---------------------------------------------------------------------------------------------------
//
// `build` is the complete ordinary verification and stays so. The three tiers below are a partition of it by what establishes the
// evidence, so a developer or an agent can choose the one that covers the behaviour changed, without reconstructing the commands.
// Every leaf module's `check` is in exactly one tier by construction (a new module lands in checkFast unless it is named below),
// so no test can escape verification by being added. The modules outside every tier are kestrel-dist/* and kestrel-docs (they hold
// no tests, which .github/scripts/check-build-lifecycle.sh enforces, and are verified by verifyDistribution and `docs`) and the
// opt-in spikes (present only with -Pkestrel.spikes, never part of `build`).
// None of the tiers assembles a distribution artifact: that is verifyDistribution.
//
//   checkFast     the unit, component, architecture, determinism and conformance tests that need no real process, and the
//                 license headers.
//   checkBackend  the backend contract against test doubles and against the real kfake sidecar, the sidecar's own Go checks (vet
//                 and the race tests) and the real-Kafka backend's tests that need no Docker.
//   checkRemote   the remote host and the Go consumer suite against it, over the real sidecar and a real host JVM.
//
// What none of them covers: the distribution (verifyDistribution, the dist CI job), the opt-in real-Kafka conformance
// (realKafkaConformance, needs Docker), the documentation build (docs) and the Docker witness. Mandatory fresh verification of any
// tier: -Pkestrel.verify.fresh.
val backendTier = setOf(":kestrel-tests:backend-contract", ":kestrel-tests:kfake-backend", ":kestrel-backends:kafka-real", ":kestrel-backends:kfake")
val remoteTier = setOf(":kestrel-tests:remote-go", ":kestrel-host")
val leafChecks = subprojects
    .filter { it.childProjects.isEmpty() && !it.path.startsWith(":kestrel-dist:") && it.path != ":kestrel-docs" && !it.path.startsWith(":kestrel-spikes:") }
    .map { it.path }

tasks.register("checkFast") {
    group = "verification"
    description = "Fast verification: every module's checks except the backend and remote tiers, and the license headers."
    dependsOn(leafChecks.filter { it !in backendTier && it !in remoteTier }.map { "$it:check" })
    dependsOn("spotlessCheck")
}
tasks.register("checkBackend") {
    group = "verification"
    description = "Backend verification: the contract against doubles and the real kfake sidecar, the sidecar's Go checks, and the real-Kafka backend's Docker-free tests."
    dependsOn(leafChecks.filter { it in backendTier }.map { "$it:check" })
}
tasks.register("checkRemote") {
    group = "verification"
    description = "Remote verification: the host and the Go consumer suite against a real host over the real sidecar."
    dependsOn(leafChecks.filter { it in remoteTier }.map { "$it:check" })
}

// Where the test time went and whether anything exceeds its budget: `./gradlew perfReport` (docs/development/build-performance.md).
apply(from = "gradle/perf-report.gradle.kts")
