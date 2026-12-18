// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

import java.io.File
import java.util.zip.ZipEntry
import java.util.zip.ZipFile
import java.util.zip.ZipOutputStream

// kestrel-host (ADR-0017, B1): the Java host of the remote control API. It owns a BackendRegistry (ADR-0014) and
// serves the versioned consumer contract kestrel.remote.v1 over gRPC, so a test in any language can open a cluster,
// reach it, read what was observed and release it. It is a driving adapter above the composition root: the domain,
// the ports and the registry know nothing of it, and generated protobuf and gRPC types stay inside this module.
//
// Child mode (the default, ADR-0017 section 2): a consumer launches `studio.goodlabs.kafka.kestrel.host.HostMain`; the
// host listens on loopback, reads its principal's credential verifier on standard input and exits when that input
// ends. The schema lives in kestrel-protocol and is compiled here by Gradle (pinned protoc, nothing generated is
// checked in on the Java side). The generated MESSAGES are compiled by kestrel-definition, which the host shares with the Java engine
// (#525, O3); only the gRPC service stubs are generated here, in the same Java package, so transport never leaves this module.
plugins {
    alias(libs.plugins.protobuf)
}

sourceSets {
    main {
        proto {
            srcDir("../kestrel-protocol/src/main/proto")
            // Only the consumer API: the backend wire (kestrel/control) is compiled by the gRPC adapter.
            exclude("kestrel/control/**")
        }
    }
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

protobuf {
    protoc {
        artifact = libs.protobuf.protoc.get().toString() + ":" + nativeClassifier + "@exe"
    }
    plugins {
        create("grpc") {
            artifact = libs.grpc.protoc.gen.java.get().toString() + ":" + nativeClassifier + "@exe"
        }
    }
    generateProtoTasks {
        all().configureEach {
            // The messages come from kestrel-definition; this module generates the service stubs alone.
            builtins.remove(builtins.getByName("java"))
            plugins {
                create("grpc")
            }
        }
    }
}

dependencies {
    api(project(":kestrel-application"))
    api(project(":kestrel-definition"))
    implementation(project(":kestrel-bootstrap"))
    implementation(libs.grpc.api)
    implementation(libs.grpc.stub)
    implementation(libs.grpc.protobuf)
    implementation(libs.protobuf.java)
    implementation(libs.grpc.netty.shaded)
    compileOnly(libs.annotations.api)

    testImplementation(libs.grpc.inprocess)
    testImplementation(libs.grpc.testing)
    // A real, discoverable backend that records nothing: the host's own tests supply a scripted one.
    testImplementation(project(":kestrel-backends:inmemory-stub"))
}

tasks.test {
    // The shared consumer contract (the catalogue of scenario ids that the Java and the Go suites both implement)
    // lives with the Go module, which is where a Go consumer finds it.
    systemProperty("kestrel.contractCatalogue", rootProject.file("kestrel-tests/remote-go/contracts/contracts.tsv").absolutePath)
    inputs.file(rootProject.file("kestrel-tests/remote-go/contracts/contracts.tsv")).withPropertyName("contractCatalogue")
}

// The host as a self-contained jar of its own classes and its third-party runtime dependencies (gRPC, protobuf, Netty),
// with the KESTREL modules left out: a non-JVM consumer that has only the pinned artifacts starts the host with
// `java -cp <this jar>:kestrel-core:kestrel-backend-kfake:<sidecar of its platform> ...HostMain`, and needs no Gradle and no
// Maven Central to do it. It is NOT a published artifact (ADR-0008, ADR-0017 "Changes it needs": the host needs its own
// verification entry first); it travels only in a pin, which is not a release. META-INF/services files are merged,
// because gRPC finds its transport through them.
//
// Legal metadata is not merged by name. Every dependency's licence and notice files (LICENSE, NOTICE, COPYING and the like at the
// jar root or in META-INF, and everything under META-INF/license/ and META-INF/licenses/) are taken from its own jar before any
// de-duplication and kept under META-INF/licenses/<group>-<artifact>-<version>/, where two dependencies cannot collide; the plain
// META-INF/LICENSE and META-INF/NOTICE of the merged jar are KESTREL's own. A dependency whose jar holds no licence text fails the
// build, unless a person has reviewed its licence and kept the text in legal/<group>-<artifact>/ (a LICENSE file and a SOURCE.txt
// saying where the text and the licence were established). META-INF/kestrel/third-party/host-dependencies.txt lists what was bundled.

/** A third-party dependency bundled into the host jar. */
class BundledDependency(val group: String, val artifact: String, val version: String, val jar: File) {
    val coordinates: String get() = "$group-$artifact-$version"
}

val legalFileName = Regex("(?i)(LICEN[SC]E|NOTICE|COPYING|COPYRIGHT|DEPENDENCIES|PATENTS|THIRD[-_ ]?PARTY)([-_. ].*)?")

/** Legal metadata of a jar: a licence or notice file at the root or in META-INF, or anything in META-INF/license(s)/. */
fun isLegalEntry(name: String): Boolean {
    if (name.endsWith("/")) return false
    val relative = name.removePrefix("META-INF/")
    if (relative.startsWith("license/") || relative.startsWith("licenses/")) return true
    return !relative.contains('/') && legalFileName.matches(relative)
}

/** A licence text, as opposed to a notice or a list of dependencies. */
fun isLicenceText(relative: String): Boolean {
    if (relative.startsWith("license/") || relative.startsWith("licenses/")) return true
    return relative.substringAfterLast('/').uppercase().let { it.startsWith("LICENSE") || it.startsWith("LICENCE") || it.startsWith("COPYING") }
}

/**
 * Writes the merged host jar. Returns nothing; fails with every dependency that has no licence text and no reviewed resolution.
 * [reviewed] is the directory of reviewed licence texts (legal/<group>-<artifact>/).
 */
fun mergeHostJar(
    out: File, version: String, own: List<File>, deps: List<BundledDependency>,
    projectLicense: File, projectNotice: File, reviewed: File,
) {
    val skipped = Regex("META-INF/[^/]+[.](SF|DSA|RSA|EC)")
    val services = linkedMapOf<String, LinkedHashSet<String>>()
    val seen = hashSetOf<String>()
    val problems = mutableListOf<String>()
    val bundled = mutableListOf<String>()
    ZipOutputStream(out.outputStream().buffered()).use { zip ->
        fun entry(name: String): ZipEntry = ZipEntry(name).also { it.time = 0 }
        fun put(name: String, bytes: ByteArray) {
            check(seen.add(name)) { "internal error: $name would be written twice" }
            zip.putNextEntry(entry(name))
            zip.write(bytes)
            zip.closeEntry()
        }
        put(
            "META-INF/MANIFEST.MF",
            ("Manifest-Version: 1.0\r\nMain-Class: studio.goodlabs.kafka.kestrel.host.HostMain\r\nMulti-Release: true\r\n" +
                "Implementation-Title: kestrel-host\r\nImplementation-Version: $version\r\n\r\n").toByteArray(),
        )
        put("META-INF/LICENSE", projectLicense.readBytes())
        put("META-INF/NOTICE", projectNotice.readBytes())

        // A jar's classes and resources; its legal files are handed to [legal] instead of being de-duplicated by name.
        fun copyJar(jar: File, legal: (String, ByteArray) -> Unit) {
            ZipFile(jar).use { z ->
                for (e in z.entries().asSequence().sortedBy { it.name }) {
                    val name = e.name
                    if (e.isDirectory || name == "META-INF/MANIFEST.MF" || name == "META-INF/INDEX.LIST" ||
                        skipped.matches(name) || name.endsWith("module-info.class")
                    ) continue
                    if (isLegalEntry(name)) {
                        legal(name.removePrefix("META-INF/"), z.getInputStream(e).readBytes())
                        continue
                    }
                    if (name.startsWith("META-INF/services/")) {
                        services.getOrPut(name) { linkedSetOf() }.addAll(
                            z.getInputStream(e).bufferedReader().readLines().map { it.trim() }.filter { it.isNotEmpty() && !it.startsWith("#") },
                        )
                        continue
                    }
                    if (!seen.add(name)) continue
                    zip.putNextEntry(entry(name))
                    z.getInputStream(e).copyTo(zip)
                    zip.closeEntry()
                }
            }
        }

        // KESTREL's own classes: the first-party jars hold no third-party legal files, and the merged jar's own are written above.
        for (jar in own) copyJar(jar) { _, _ -> }

        for (dep in deps.sortedBy { it.coordinates }) {
            val kept = mutableListOf<String>()
            copyJar(dep.jar) { relative, bytes ->
                put("META-INF/licenses/${dep.coordinates}/$relative", bytes)
                kept += relative
            }
            if (kept.none { isLicenceText(it) }) {
                val dir = File(reviewed, "${dep.group}-${dep.artifact}")
                val files = dir.listFiles()?.filter { it.isFile }?.sortedBy { it.name } ?: emptyList()
                if (files.none { isLicenceText(it.name) } || files.none { it.name == "SOURCE.txt" }) {
                    problems += "${dep.coordinates} (${dep.jar.name}) holds no licence text, and ${reviewed.name}/${dir.name}/ has no reviewed one. " +
                        "Find the licence the project publishes for ${dep.group}:${dep.artifact}, and keep its text as LICENSE and a SOURCE.txt " +
                        "saying where you established it in ${reviewed.name}/${dir.name}/."
                } else {
                    for (f in files) put("META-INF/licenses/${dep.coordinates}/${f.name}", f.readBytes())
                }
            }
            bundled += dep.coordinates
        }
        put(
            "META-INF/kestrel/third-party/host-dependencies.txt",
            ("# Third-party dependencies bundled into this jar; their licence and notice files are under META-INF/licenses/<entry>/.\n" +
                bundled.joinToString("\n", postfix = "\n")).toByteArray(),
        )
        for ((name, providers) in services.toSortedMap()) put(name, (providers.joinToString("\n") + "\n").toByteArray())
    }
    if (problems.isNotEmpty()) {
        out.delete()
        throw GradleException("the host jar cannot preserve the licence of every dependency it bundles:\n  - " + problems.joinToString("\n  - "))
    }
}

val hostAllJar by tasks.registering {
    description = "Builds the host and its third-party runtime dependencies into one jar (for a pin; never published)."
    val hostJar = tasks.named<Jar>("jar")
    dependsOn(hostJar)
    val thirdPartyView = configurations.named("runtimeClasspath").map { classpath ->
        classpath.incoming.artifactView { componentFilter { it !is org.gradle.api.artifacts.component.ProjectComponentIdentifier } }
    }
    val thirdParty = thirdPartyView.map { it.files }
    val thirdPartyArtifacts = thirdPartyView.flatMap { it.artifacts.resolvedArtifacts }
    val out = layout.buildDirectory.file("libs/kestrel-host-${project.version}-all.jar")
    val projectLicense = rootProject.layout.projectDirectory.file("LICENSE")
    val projectNotice = rootProject.layout.projectDirectory.file("NOTICE")
    val reviewedLegal = layout.projectDirectory.dir("legal")
    inputs.files(hostJar.map { it.archiveFile })
    inputs.files(thirdParty)
    inputs.files(projectLicense, projectNotice)
    inputs.files(reviewedLegal.asFileTree).withPathSensitivity(PathSensitivity.RELATIVE).withPropertyName("reviewedLegal")
    outputs.file(out)
    doLast {
        val deps = thirdPartyArtifacts.get().sortedBy { it.file.name }.map { a ->
            val id = a.id.componentIdentifier as? org.gradle.api.artifacts.component.ModuleComponentIdentifier
                ?: throw GradleException("${a.file.name} is bundled into the host jar but is not a module dependency, so its licence cannot be attributed")
            BundledDependency(id.group, id.module, id.version, a.file)
        }
        mergeHostJar(
            out.get().asFile, project.version.toString(), listOf(hostJar.get().archiveFile.get().asFile), deps,
            projectLicense.asFile, projectNotice.asFile, reviewedLegal.asFile,
        )
    }
}

// Behavioural acceptance of the merge, on fixtures: two dependency jars whose legal files collide by name keep both texts under their own
// paths, KESTREL's own LICENSE and NOTICE are the plain ones, nested licence directories are kept, and a dependency with no licence
// text fails with a message that says what to do (and passes once a reviewed text is supplied).
val verifyHostLegalMerge by tasks.registering {
    description = "Proves the host jar keeps the colliding licence and notice files of its dependencies and refuses one with no licence."
    group = "verification"
    val work = layout.buildDirectory.dir("legal-merge-fixture")
    doLast {
        val dir = work.get().asFile
        dir.deleteRecursively()
        dir.mkdirs()
        fun jar(name: String, vararg entries: Pair<String, String>): File =
            File(dir, name).also { f ->
                ZipOutputStream(f.outputStream()).use { z ->
                    for ((n, c) in entries) { z.putNextEntry(ZipEntry(n)); z.write(c.toByteArray()); z.closeEntry() }
                }
            }
        val license = File(dir, "PROJECT-LICENSE").also { it.writeText("project licence") }
        val notice = File(dir, "PROJECT-NOTICE").also { it.writeText("project notice") }
        val own = jar("own.jar", "p/Own.class" to "own")
        val a = jar("a-1.jar", "META-INF/LICENSE" to "licence of a", "META-INF/NOTICE" to "notice of a", "NOTICE.txt" to "root notice of a", "a/A.class" to "a")
        val b = jar("b-2.jar", "META-INF/LICENSE" to "licence of b", "META-INF/NOTICE" to "notice of b", "META-INF/license/LICENSE.zzz.txt" to "nested licence of b", "b/B.class" to "b")
        val c = jar("c-3.jar", "c/C.class" to "c")
        val reviewed = File(dir, "legal").also { it.mkdirs() }
        val deps = listOf(BundledDependency("g", "a", "1", a), BundledDependency("g", "b", "2", b))
        val problems = mutableListOf<String>()

        val merged = File(dir, "merged.jar")
        mergeHostJar(merged, "1", listOf(own), deps, license, notice, reviewed)
        ZipFile(merged).use { z ->
            fun text(n: String) = z.getEntry(n)?.let { String(z.getInputStream(it).readBytes()) }
            val expected = mapOf(
                "META-INF/LICENSE" to "project licence", "META-INF/NOTICE" to "project notice",
                "META-INF/licenses/g-a-1/LICENSE" to "licence of a", "META-INF/licenses/g-a-1/NOTICE" to "notice of a",
                "META-INF/licenses/g-a-1/NOTICE.txt" to "root notice of a",
                "META-INF/licenses/g-b-2/LICENSE" to "licence of b", "META-INF/licenses/g-b-2/NOTICE" to "notice of b",
                "META-INF/licenses/g-b-2/license/LICENSE.zzz.txt" to "nested licence of b",
            )
            for ((n, t) in expected) if (text(n) != t) problems += "$n should hold \"$t\" but holds ${text(n)?.let { "\"$it\"" } ?: "nothing"}"
            for (n in listOf("p/Own.class", "a/A.class", "b/B.class")) if (z.getEntry(n) == null) problems += "$n is missing from the merged classes"
            if (z.getEntry("META-INF/license/LICENSE.zzz.txt") != null) problems += "a dependency's legal file was also written under its plain name"
            val listed = text("META-INF/kestrel/third-party/host-dependencies.txt")
            if (listed == null || !listed.contains("g-a-1") || !listed.contains("g-b-2")) problems += "host-dependencies.txt does not list both dependencies"
        }

        val withC = deps + BundledDependency("g", "c", "3", c)
        val refused = runCatching { mergeHostJar(File(dir, "refused.jar"), "1", listOf(own), withC, license, notice, reviewed) }.exceptionOrNull()
        if (refused == null) problems += "a dependency with no licence text was accepted"
        else if (!refused.message.orEmpty().contains("g-c-3") || !refused.message.orEmpty().contains("legal/g-c/")) problems += "the refusal does not name the dependency and the resolution: ${refused.message}"
        if (File(dir, "refused.jar").exists()) problems += "a jar was left behind after the refusal"
        File(reviewed, "g-c").mkdirs()
        File(reviewed, "g-c/LICENSE").writeText("reviewed licence of c")
        val incomplete = runCatching { mergeHostJar(File(dir, "incomplete.jar"), "1", listOf(own), withC, license, notice, reviewed) }.exceptionOrNull()
        if (incomplete == null) problems += "a reviewed resolution without a SOURCE.txt was accepted"
        File(reviewed, "g-c/SOURCE.txt").writeText("fixture")
        val resolved = File(dir, "resolved.jar")
        mergeHostJar(resolved, "1", listOf(own), withC, license, notice, reviewed)
        ZipFile(resolved).use { z ->
            val e = z.getEntry("META-INF/licenses/g-c-3/LICENSE")
            if (e == null || String(z.getInputStream(e).readBytes()) != "reviewed licence of c") problems += "the reviewed licence of c was not kept"
        }
        if (problems.isNotEmpty()) throw GradleException("the host legal merge is wrong:\n  - " + problems.joinToString("\n  - "))
    }
}
