// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// Distribution checks (ADR-0008, #31). The four published artifacts are built by the modules under
// this one; this file publishes them to a LOCAL staging repository, never anywhere else, and inspects
// what was produced. Nothing here deploys: `verifyDistribution` is the dry run the release workflow
// and CI both run, with or without signing credentials.
//
//   ./gradlew :kestrel-dist:verifyDistribution      publish to build/staging-repo and check it
//   ./gradlew :kestrel-dist:releaseAssets           the GitHub Release files: executables, the pinned distribution archive, SHA256SUMS
//   ./gradlew :kestrel-dist:verifyReleasePinnedAsset  dry run of the archive asset: staged, listed in SHA256SUMS, consumed by the pin script; nothing published
//
// Properties: -Pkestrel.release (build exactly the released version of version.txt, not its SNAPSHOT).
import java.io.File
import java.io.RandomAccessFile
import java.security.MessageDigest
import java.util.zip.ZipFile
import javax.xml.parsers.DocumentBuilderFactory
import javax.xml.xpath.XPathFactory

val releaseVersion = project.version.toString()
val isSnapshot = releaseVersion.endsWith("-SNAPSHOT")

val mavenGroup = "studio.goodlabs.kafka.kestrel"
val stagingRepo = rootProject.layout.buildDirectory.dir("staging-repo")
val releaseDir = rootProject.layout.buildDirectory.dir("release")
val core = "kestrel-core"
val backend = "kestrel-backend-kfake"
val sidecar = "kestrel-backend-kfake-sidecar"
val junit = "kestrel-junit5"
// The optional managed workload executor (ADR-0008, #344): the Kafka client adapter that runs a catalogue scenario's workload.
val kafkaActors = "kestrel-kafka-actors"
// The real Kafka backend (ADR-0021): the backend needs no Docker; the managed provisioner is the artifact that adds a container library.
val kafkaBackend = "kestrel-backend-kafka"
val kafkaManaged = "kestrel-backend-kafka-managed"
val artifactIds = listOf(core, backend, sidecar, junit, kafkaBackend, kafkaManaged, kafkaActors)
val platforms = listOf("linux-amd64", "linux-arm64", "darwin-arm64", "darwin-amd64", "windows-amd64")
val internalModules = setOf("kestrel-domain", "kestrel-application", "kestrel-bootstrap", "compatibility-registry", "kestrel-adapters", "grpc", "junit5", "kafka-actors", "kafka-real", "kafka-real-managed")

val publishTasks = artifactIds.map { ":kestrel-dist:$it:publishAllPublicationsToStagingRepository" }

val cleanStagingRepo by tasks.registering(Delete::class) {
    delete(stagingRepo)
}

val publishToStaging by tasks.registering {
    description = "Publishes the artifacts to the local staging repository, the only place this build publishes to."
    dependsOn(cleanStagingRepo, publishTasks)
}
// The repository is emptied before ANY publication task writes to it, not only before the aggregate one:
// a snapshot is published under a timestamp, so a leftover from an earlier run would be mistaken for this one.
gradle.projectsEvaluated {
    artifactIds.forEach { id ->
        project(":kestrel-dist:$id").tasks.withType<PublishToMavenRepository>().matching { it.repository.name == "staging" }
            .configureEach { dependsOn(cleanStagingRepo) }
    }
}

// The distribution artifacts are assembled by the distribution gates, never by the ordinary build. kestrel-backend-kfake embeds the
// SHA-256 of the sidecar of every supported platform, so assembling it means cross-compiling five executables, which establishes
// nothing about the code a developer is changing. `build` therefore leaves these modules out; verifyDistribution, publishToStaging
// and the release tasks reach every one of them through their publication tasks, so nothing is published or verified that was not
// assembled whole, with every platform. There is no partial or development variant of any of these artifacts to mistake for one.
// (Assembling one on purpose, `:kestrel-dist:<module>:assemble` or `:jar`, still builds it completely.)
gradle.projectsEvaluated {
    artifactIds.forEach { id -> project(":kestrel-dist:$id").tasks.named("build") { setDependsOn(emptyList<Any>()) } }
}

val verifyReproducibleSidecar by tasks.registering {
    description = "Builds the linux-amd64 sidecar twice and requires identical bytes."
    dependsOn(":kestrel-dist:$sidecar:buildSidecar-linux-amd64", ":kestrel-dist:$sidecar:rebuildSidecar-linux-amd64")
    doLast {
        val dir = rootProject.project(":kestrel-dist:$sidecar").layout.buildDirectory.dir("sidecar").get().asFile
        val first = File(dir, "linux-amd64/kestrel-kfake")
        val second = File(dir, "rebuild/kestrel-kfake")
        if (sha256(first) != sha256(second)) {
            throw GradleException("the sidecar is not reproducible: two builds of linux-amd64 differ (${sha256(first)} vs ${sha256(second)})")
        }
    }
}

fun sha256(file: File): String = sha256(file.readBytes())
fun sha256(bytes: ByteArray): String = MessageDigest.getInstance("SHA-256").digest(bytes).joinToString("") { "%02x".format(it) }

fun fail(problems: List<String>, what: String) {
    if (problems.isNotEmpty()) {
        throw GradleException("$what:\n  - " + problems.joinToString("\n  - "))
    }
}

/** A staged file: its name without the artifact prefix, split into classifier, type and suffix. */
data class Staged(val file: File, val classifier: String, val type: String, val suffix: String)

fun versionDir(artifactId: String): File =
    File(stagingRepo.get().asFile, mavenGroup.replace('.', '/') + "/$artifactId/$releaseVersion")

fun staged(artifactId: String): List<Staged> {
    val dir = versionDir(artifactId)
    if (!dir.isDirectory) return emptyList()
    val prefix = if (isSnapshot) {
        Regex("^" + Regex.escape("$artifactId-" + releaseVersion.removeSuffix("-SNAPSHOT")) + "-\\d{8}\\.\\d{6}-\\d+")
    } else {
        Regex("^" + Regex.escape("$artifactId-$releaseVersion"))
    }
    val shape = Regex("^(?:-([A-Za-z0-9_]+(?:-[A-Za-z0-9_]+)*))?\\.(jar|pom)(?:\\.(md5|sha1|sha256|sha512|asc))?$")
    return (dir.listFiles() ?: emptyArray()).sortedBy { it.name }.mapNotNull { f ->
        val head = prefix.find(f.name) ?: return@mapNotNull null
        val m = shape.find(f.name.substring(head.value.length)) ?: return@mapNotNull null
        Staged(f, m.groupValues[1], m.groupValues[2], m.groupValues[3])
    }
}

fun pom(artifactId: String): org.w3c.dom.Document {
    val f = staged(artifactId).single { it.type == "pom" && it.suffix == "" }.file
    return DocumentBuilderFactory.newInstance().newDocumentBuilder().parse(f)
}

fun xpath(doc: org.w3c.dom.Document, expr: String): String = XPathFactory.newInstance().newXPath().evaluate(expr, doc).trim()

fun entries(jar: File): List<String> = ZipFile(jar).use { z -> z.entries().asSequence().map { it.name }.toList() }

fun entryBytes(jar: File, name: String): ByteArray = ZipFile(jar).use { z ->
    val e = z.getEntry(name) ?: throw GradleException("${jar.name} has no $name")
    z.getInputStream(e).readBytes()
}

fun manifestVersion(jar: File): String? =
    String(entryBytes(jar, "META-INF/MANIFEST.MF")).lines().firstOrNull { it.startsWith("Implementation-Version:") }?.substringAfter(":")?.trim()

fun primaryJar(artifactId: String, classifier: String = ""): File =
    staged(artifactId).single { it.type == "jar" && it.suffix == "" && it.classifier == classifier }.file

val verifyStagedRepository by tasks.registering {
    description = "Checks the files, POM metadata and checksums of everything in the staging repository."
    dependsOn(publishToStaging)
    doLast {
        val problems = mutableListOf<String>()
        for (id in artifactIds) {
            val files = staged(id)
            if (files.isEmpty()) {
                problems += "$id: nothing was staged in ${versionDir(id)}"
                continue
            }
            val classifiers = (listOf("", "sources", "javadoc") + if (id == sidecar) platforms else emptyList())
            for (c in classifiers) {
                val label = if (c.isEmpty()) "main jar" else "$c jar"
                val jar = files.firstOrNull { it.type == "jar" && it.suffix == "" && it.classifier == c }
                if (jar == null) {
                    problems += "$id: the $label is missing"
                    continue
                }
                for (sum in listOf("md5", "sha1", "sha256", "sha512")) {
                    if (files.none { it.type == "jar" && it.suffix == sum && it.classifier == c }) problems += "$id: the $label has no .$sum checksum"
                }
            }
            if (files.none { it.type == "pom" && it.suffix == "" }) {
                problems += "$id: no POM"
                continue
            }
            val unexpected = files.filter { it.type == "jar" && it.classifier !in classifiers }.map { it.classifier }.distinct()
            if (unexpected.isNotEmpty()) problems += "$id: unexpected classifiers $unexpected"

            val doc = pom(id)
            for ((field, expr) in mapOf(
                "name" to "/project/name", "description" to "/project/description", "url" to "/project/url",
                "licence name" to "/project/licenses/license/name", "licence url" to "/project/licenses/license/url",
                "scm url" to "/project/scm/url", "scm connection" to "/project/scm/connection",
                "developer" to "/project/developers/developer/id",
            )) {
                if (xpath(doc, expr).isEmpty()) problems += "$id: the POM has no $field"
            }
            if (xpath(doc, "/project/groupId") != mavenGroup) problems += "$id: the POM group is ${xpath(doc, "/project/groupId")}, not $mavenGroup"
            if (xpath(doc, "/project/artifactId") != id) problems += "$id: the POM artifactId is ${xpath(doc, "/project/artifactId")}"
            if (xpath(doc, "/project/version") != releaseVersion) problems += "$id: the POM version is ${xpath(doc, "/project/version")}, not $releaseVersion"
            val dependencies = (1..50).map { i -> xpath(doc, "/project/dependencies/dependency[$i]/artifactId") }.takeWhile { it.isNotEmpty() }
            dependencies.filter { it in internalModules || it == "kestrel-tests" }.forEach { problems += "$id: the POM depends on the internal module $it, which is not published" }
        }
        val coreDeps = (1..50).map { i -> xpath(pom(core), "/project/dependencies/dependency[$i]/artifactId") }.takeWhile { it.isNotEmpty() }
        // The definition codec (#525, O3) is the core's one use of protobuf: its runtime is the core's one dependency, and no transport is.
        if (coreDeps != listOf("protobuf-java")) problems += "$core must depend on protobuf-java alone (the definition codec's runtime; it is transport-free otherwise), but depends on $coreDeps"
        val backendDeps = (1..50).map { i -> xpath(pom(backend), "/project/dependencies/dependency[$i]/artifactId") }.takeWhile { it.isNotEmpty() }
        if (core !in backendDeps) problems += "$backend must depend on $core, its dependencies are $backendDeps"
        // The JUnit adapter is optional and backend-independent: it needs the core and JUnit, and chooses no backend.
        val junitDeps = (1..50).map { i -> xpath(pom(junit), "/project/dependencies/dependency[$i]/artifactId") }.takeWhile { it.isNotEmpty() }
        if (core !in junitDeps) problems += "$junit must depend on $core, its dependencies are $junitDeps"
        if (junitDeps.any { it == backend || it == sidecar || it.contains("grpc") }) problems += "$junit must not choose a backend or transport, its dependencies are $junitDeps"
        if (junitDeps.none { it == "junit-jupiter-api" }) problems += "$junit must depend on junit-jupiter-api, its dependencies are $junitDeps"
        // The real Kafka backend needs the core and the Kafka client and nothing that needs Docker; the managed provisioner adds the
        // container library and the backend, and chooses nothing else.
        val kafkaDeps = (1..50).map { i -> xpath(pom(kafkaBackend), "/project/dependencies/dependency[$i]/artifactId") }.takeWhile { it.isNotEmpty() }
        if (core !in kafkaDeps) problems += "$kafkaBackend must depend on $core, its dependencies are $kafkaDeps"
        if (kafkaDeps.none { it == "kafka-clients" }) problems += "$kafkaBackend must depend on kafka-clients, its dependencies are $kafkaDeps"
        if (kafkaDeps.any { it == "testcontainers" || it == kafkaManaged || it == backend || it == sidecar || it.contains("grpc") }) {
            problems += "$kafkaBackend must need no container library, no other backend and no transport, its dependencies are $kafkaDeps"
        }
        val managedDeps = (1..50).map { i -> xpath(pom(kafkaManaged), "/project/dependencies/dependency[$i]/artifactId") }.takeWhile { it.isNotEmpty() }
        if (kafkaBackend !in managedDeps) problems += "$kafkaManaged must depend on $kafkaBackend, its dependencies are $managedDeps"
        if (managedDeps.none { it == "testcontainers" }) problems += "$kafkaManaged must depend on testcontainers, its dependencies are $managedDeps"
        // The managed executor needs the core and the Kafka client, declared and not bundled, and chooses no backend or transport.
        val actorDeps = (1..50).map { i -> xpath(pom(kafkaActors), "/project/dependencies/dependency[$i]/artifactId") }.takeWhile { it.isNotEmpty() }
        if (core !in actorDeps) problems += "$kafkaActors must depend on $core, its dependencies are $actorDeps"
        if (actorDeps.none { it == "kafka-clients" }) problems += "$kafkaActors must depend on kafka-clients, its dependencies are $actorDeps"
        if (actorDeps.any { it == backend || it == sidecar || it == kafkaBackend || it == kafkaManaged || it == "testcontainers" || it.contains("grpc") }) {
            problems += "$kafkaActors must choose no backend, container library or transport, its dependencies are $actorDeps"
        }
        fail(problems, "the staged repository is not a valid distribution")
    }
}

/**
 * The third-party notices of a sidecar jar, which embeds a compiled Go executable: GO-DEPENDENCIES.txt names each package the executable
 * is compiled from with its identified licence, modules/ holds the licence and notice files found for them, go-standard-library/ the
 * Go distribution's own.
 */
fun goNoticeProblems(jar: File, platform: String): List<String> {
    val root = "META-INF/kestrel/third-party/go/"
    val problems = mutableListOf<String>()
    val all = entries(jar).toSet()
    val index = root + "GO-DEPENDENCIES.txt"
    if (index !in all) return listOf("${jar.name} embeds a Go executable but has no $index (third-party notices for $platform)")
    val listed = String(entryBytes(jar, index)).lines().filter { it.isNotBlank() && !it.startsWith("#") }
    val packages = listed.map { it.substringBefore('\t') to it.substringAfter('\t', "") }
    for (needed in listOf("github.com/twmb/franz-go/pkg/kfake", "google.golang.org/grpc", "google.golang.org/protobuf")) {
        if (packages.none { it.first.startsWith(needed) }) problems += "${jar.name}: $index does not list $needed, which the executable is compiled from"
    }
    packages.filter { it.second.isBlank() || it.second.equals("Unknown", ignoreCase = true) }
        .forEach { problems += "${jar.name}: the licence of ${it.first} is not identified" }
    val licenceFiles = all.filter { it.startsWith(root + "modules/") && !it.endsWith("/") }
    if (licenceFiles.none { it.startsWith(root + "modules/github.com/twmb/franz-go/pkg/kfake/LICENSE") }) problems += "${jar.name} carries no licence of the vendored kfake"
    if (licenceFiles.none { it.startsWith(root + "modules/google.golang.org/grpc/NOTICE") }) problems += "${jar.name} does not preserve the NOTICE file of grpc-go"
    // Every listed package has a licence file in its own directory or in a parent of it (a module's licence sits at the module root).
    for ((pkg, _) in packages) {
        var dir: String? = pkg
        var found = false
        while (dir != null && !found) {
            val here = root + "modules/" + dir + "/"
            found = licenceFiles.any { f -> f.startsWith(here) && !f.removePrefix(here).contains('/') && f.substringAfterLast('/').uppercase().let { n -> n.startsWith("LICENSE") || n.startsWith("COPYING") } }
            dir = if (dir.contains('/')) dir.substringBeforeLast('/') else null
        }
        if (!found) problems += "${jar.name}: no licence file for $pkg under ${root}modules/"
    }
    for (std in listOf("LICENSE", "PATENTS")) if (root + "go-standard-library/$std" !in all) problems += "${jar.name} carries no Go standard library $std"
    return problems
}

val verifyArtifactContents by tasks.registering {
    description = "Checks what is inside the jars: boundaries, licence, checksums and executables, and runs the host sidecar."
    dependsOn(verifyStagedRepository)
    doLast {
        val problems = mutableListOf<String>()
        val base = "studio/goodlabs/kafka/kestrel/"

        // kestrel-core: the core packages only, and no transport.
        val coreJar = primaryJar(core)
        val coreEntries = entries(coreJar)
        // The definition codec's generated consumer-API messages (host/wire) belong to it; no service stub and no other host class does.
        val coreAllowed = listOf("domain", "application", "bootstrap", "api", "adapters/compatibility", "definition", "host/wire").map { base + it + "/" }
        coreEntries.filter { it.endsWith(".class") && coreAllowed.none { p -> it.startsWith(p) } }
            .forEach { problems += "$core contains a class outside the core packages: $it" }
        coreEntries.filter { it.contains("grpc") || it.contains("Grpc") || it.contains("inmemory") }
            .forEach { problems += "$core must be transport-free and free of test doubles, but contains $it" }
        coreEntries.filter { it.startsWith("com/google/protobuf/") }
            .forEach { problems += "$core must not bundle the protobuf runtime (it is a declared dependency), but contains $it" }
        coreEntries.filter { it.contains("/wire/") && !it.startsWith(base + "host/wire/") }
            .forEach { problems += "$core holds generated wire classes outside the definition codec's messages: $it" }
        if (coreEntries.none { it.startsWith(base + "definition/") }) problems += "$core has no definition codec"
        if (coreEntries.none { it.startsWith(base + "domain/") }) problems += "$core has no domain classes"
        if (coreEntries.none { it.startsWith(base + "bootstrap/") }) problems += "$core has no composition root"

        // kestrel-backend-kfake: the gRPC adapter, none of the core.
        val backendJar = primaryJar(backend)
        val backendEntries = entries(backendJar)
        backendEntries.filter { it.endsWith(".class") && !it.startsWith(base + "adapters/grpc/") }
            .forEach { problems += "$backend contains a class outside the gRPC adapter: $it" }
        if (backendEntries.none { it.startsWith(base + "adapters/grpc/") }) problems += "$backend has no adapter classes"
        if (backendEntries.none { it.contains("/wire/") }) problems += "$backend has no generated control-protocol classes"

        // kestrel-junit5: the adapter's own package only, and neither the core nor a transport inside it.
        val junitEntries = entries(primaryJar(junit))
        junitEntries.filter { it.endsWith(".class") && !it.startsWith(base + "adapters/junit5/") }
            .forEach { problems += "$junit contains a class outside the JUnit adapter: $it" }
        if (junitEntries.none { it.startsWith(base + "adapters/junit5/") }) problems += "$junit has no adapter classes"
        if (junitEntries.none { it.endsWith("KestrelExtension.class") }) problems += "$junit has no KestrelExtension"
        junitEntries.filter { it.contains("grpc") || it.contains("protobuf") }.forEach { problems += "$junit must be transport-free, but contains $it" }

        // kestrel-kafka-actors: the executor's own package only, with its provider; neither the core, a transport nor the Kafka client inside it.
        val actorEntries = entries(primaryJar(kafkaActors))
        actorEntries.filter { it.endsWith(".class") && !it.startsWith(base + "adapters/kafkaactors/") }
            .forEach { problems += "$kafkaActors contains a class outside the executor adapter: $it" }
        if (actorEntries.none { it.endsWith("/KafkaActorExecutorProvider.class") }) problems += "$kafkaActors has no executor provider"
        actorEntries.filter { it.contains("grpc") || it.contains("protobuf") || it.startsWith("org/apache/kafka/") }
            .forEach { problems += "$kafkaActors must neither bundle a transport nor the Kafka client, but contains $it" }

        // kestrel-backend-kafka: the real Kafka backend's own package, none of the core, none of the managed provisioner, no container library.
        val kafkaEntries = entries(primaryJar(kafkaBackend))
        kafkaEntries.filter { it.endsWith(".class") && (!it.startsWith(base + "backends/kafka/") || it.startsWith(base + "backends/kafka/managed/")) }
            .forEach { problems += "$kafkaBackend contains a class outside the real Kafka backend: $it" }
        if (kafkaEntries.none { it.endsWith("/RealKafkaBackendProvider.class") }) problems += "$kafkaBackend has no provider"
        if (kafkaEntries.none { it == "META-INF/services/studio.goodlabs.kafka.kestrel.application.port.out.BackendProvider" }) {
            problems += "$kafkaBackend does not register its provider for ServiceLoader"
        }
        kafkaEntries.filter { it.contains("testcontainers") || it.contains("dockerjava") }
            .forEach { problems += "$kafkaBackend must need no container library, but contains $it" }

        // kestrel-backend-kafka-managed: the managed provisioner's own package only, registered as a provisioner.
        val managedEntries = entries(primaryJar(kafkaManaged))
        managedEntries.filter { it.endsWith(".class") && !it.startsWith(base + "backends/kafka/managed/") }
            .forEach { problems += "$kafkaManaged contains a class outside the managed provisioner: $it" }
        if (managedEntries.none { it.endsWith("/ManagedKafkaProvisioner.class") }) problems += "$kafkaManaged has no provisioner"
        if (managedEntries.none { it == "META-INF/services/studio.goodlabs.kafka.kestrel.backends.kafka.KafkaClusterProvisioner" }) {
            problems += "$kafkaManaged does not register its provisioner for ServiceLoader"
        }

        // The classes need no newer Java than the declared minimum (kestrel.javaRelease): a consumer on that Java loads them.
        val maxMajor = providers.gradleProperty("kestrel.javaRelease").get().toInt() + 44
        for (id in listOf(core, backend, junit, kafkaBackend, kafkaManaged, kafkaActors)) {
            val jar = primaryJar(id)
            java.util.zip.ZipFile(jar).use { z ->
                z.entries().asSequence().filter { it.name.endsWith(".class") && !it.name.startsWith("META-INF/versions/") }.forEach { e ->
                    val head = z.getInputStream(e).use { it.readNBytes(8) }
                    val major = ((head[6].toInt() and 0xff) shl 8) or (head[7].toInt() and 0xff)
                    if (major > maxMajor) problems += "${jar.name}: ${e.name} is class file version $major, newer than Java ${maxMajor - 44}"
                }
            }
        }

        // Every jar says it is this release and carries the licence.
        for (id in artifactIds) {
            for (s in staged(id).filter { it.type == "jar" && it.suffix == "" }) {
                val v = manifestVersion(s.file)
                if (v != releaseVersion) problems += "${s.file.name}: Implementation-Version is $v, not $releaseVersion"
                if ("META-INF/LICENSE" !in entries(s.file)) problems += "${s.file.name} does not carry the licence"
                if ("META-INF/NOTICE" !in entries(s.file)) problems += "${s.file.name} does not carry the project NOTICE"
            }
        }

        // The checksums the backend embeds are those of the executables the sidecar jars contain.
        val recorded = String(entryBytes(backendJar, "META-INF/kestrel/sidecar-checksums.properties")).lines()
            .filter { it.isNotBlank() && !it.startsWith("#") }.associate { it.substringBefore("=") to it.substringAfter("=") }
        if (recorded.keys != platforms.toSet()) problems += "the embedded checksums cover ${recorded.keys}, not $platforms"
        val magic = mapOf(
            "linux" to byteArrayOf(0x7f, 0x45, 0x4c, 0x46),
            "windows" to byteArrayOf(0x4d, 0x5a),
            "darwin-a" to byteArrayOf(0xcf.toByte(), 0xfa.toByte(), 0xed.toByte(), 0xfe.toByte()),
        )
        var hostExecutable: File? = null
        val hostPlatform = System.getProperty("os.name").lowercase().let { os ->
            val arch = if (System.getProperty("os.arch").lowercase() in listOf("aarch64", "arm64")) "arm64" else "amd64"
            (if (os.contains("win")) "windows" else if (os.contains("mac")) "darwin" else "linux") + "-" + arch
        }
        for (p in platforms) {
            val jar = primaryJar(sidecar, p)
            val name = if (p.startsWith("windows")) "kestrel-kfake.exe" else "kestrel-kfake"
            val entry = "META-INF/kestrel/sidecar/$p/$name"
            val inside = entries(jar).filter { it.startsWith("META-INF/kestrel/sidecar/") && !it.endsWith("/") }
            if (inside != listOf(entry)) problems += "${jar.name} must contain exactly $entry, but contains $inside"
            val bytes = entryBytes(jar, entry)
            if (sha256(bytes) != recorded[p]) problems += "$p: the executable in the jar (${sha256(bytes)}) is not the one whose checksum $backend embeds (${recorded[p]})"
            val head = when {
                p.startsWith("linux") -> magic.getValue("linux")
                p.startsWith("windows") -> magic.getValue("windows")
                else -> magic.getValue("darwin-a")
            }
            if (!bytes.take(head.size).toByteArray().contentEquals(head)) problems += "$p: the executable is not a binary of that platform"
            if (p == hostPlatform) {
                val tmp = File(temporaryDir, name)
                tmp.writeBytes(bytes)
                tmp.setExecutable(true)
                hostExecutable = tmp
            }
        }
        // The sources of the sidecar never include the feasibility spike (#12).
        val sourcesJar = staged(sidecar).single { it.type == "jar" && it.suffix == "" && it.classifier == "sources" }.file
        entries(sourcesJar).filter { it.startsWith("spike/") || it.contains("spike-broker") }.forEach { problems += "the sidecar sources contain the spike: $it" }

        // The sources carry the vendored kfake (BSD-3-Clause, modified): its licence and the record of the modifications travel with it.
        val sourceEntries = entries(sourcesJar).toSet()
        for (required in listOf("third_party/kfake/LICENSE", "third_party/kfake/PATCHES.md")) {
            if (required !in sourceEntries) problems += "${sourcesJar.name} includes the vendored kfake source but not $required"
        }

        // Every platform jar embeds a compiled Go executable, so it carries the notices of what that executable was compiled from.
        for (p in platforms) problems += goNoticeProblems(primaryJar(sidecar, p), p)

        // The executable of this machine is run: it must be this release.
        val exe = hostExecutable
        if (exe == null) {
            problems += "no sidecar was packaged for this machine ($hostPlatform), so its version could not be checked"
        } else {
            val proc = ProcessBuilder(exe.absolutePath, "--version").redirectErrorStream(true).start()
            val out = proc.inputStream.bufferedReader().readText().trim()
            proc.waitFor()
            if (out != "kestrel-kfake $releaseVersion") problems += "the $hostPlatform sidecar reports \"$out\", expected \"kestrel-kfake $releaseVersion\""
        }
        fail(problems, "the artifacts are not a valid distribution")
    }
}

// ---- package classification (ADR-0008, #114) ----------------------------------------------------------
//
// Every package that holds a class in a published jar is classified in package-classification.txt, the one
// home of the designated public-package list that the architecture tests read too. An unclassified package
// is a new decision nobody took (is it API or implementation?) and fails the distribution. Offline and
// deterministic: it reads the staged jars and one file.

/** One line of the classification file: a pattern and whether it designates implementation. */
data class PackageRule(val pattern: String, val internal: Boolean, val regex: Regex)

/** The shapes of an ArchUnit package pattern: a name, `x..` (x and below) and `..x..` / `a..b` (any segments). */
fun packagePatternRegex(pattern: String): Regex {
    require('*' !in pattern && pattern.isNotEmpty()) { "unsupported package pattern '$pattern' (a name, x.., ..x.. or a..b)" }
    val parts = pattern.split("..")
    val sb = StringBuilder()
    parts.forEachIndexed { i, part ->
        when {
            i == 0 -> if (part.isEmpty()) sb.append("(?:.*\\.)?") else sb.append(Regex.escape(part))
            i == parts.size - 1 && part.isEmpty() -> sb.append("(?:\\..*)?")
            part.isEmpty() -> throw IllegalArgumentException("unsupported package pattern '$pattern'")
            parts[0].isEmpty() && i == 1 -> sb.append(Regex.escape(part))
            else -> sb.append("\\.(?:.*\\.)?").append(Regex.escape(part))
        }
    }
    return Regex(sb.toString())
}

/** The kinds of an entry: the three API levels (consumer, authoring, spi; ADR-0008) and internal. Whether a package is public is all this check needs of them. */
val packageClassificationKinds = listOf("public-consumer", "public-authoring", "public-spi", "internal")

fun parsePackageRules(lines: List<String>): List<PackageRule> = lines.map { it.trim() }.filter { it.isNotEmpty() && !it.startsWith("#") }.map { line ->
    val parts = line.split(Regex("\\s+"))
    if (parts.size != 2 || parts[0] !in packageClassificationKinds) throw GradleException("package-classification.txt: not '<${packageClassificationKinds.joinToString("|")}> <pattern>': $line")
    PackageRule(parts[1], parts[0] == "internal", packagePatternRegex(parts[1]))
}

/** "public", "internal" or "unclassified": internal wins over public, and no match is unclassified. */
fun classifyPackage(rules: List<PackageRule>, pkg: String): String {
    val matching = rules.filter { it.regex.matches(pkg) }
    return when {
        matching.any { it.internal } -> "internal"
        matching.isNotEmpty() -> "public"
        else -> "unclassified"
    }
}

/** The packages of the classes in a jar (a versioned copy counts as its package), `""` for the default package. */
fun packagesOf(jar: File): Set<String> = entries(jar).filter { it.endsWith(".class") && it.substringAfterLast('/') != "module-info.class" }
    .map { it.removePrefix("META-INF/versions/").let { e -> if (e.length < it.length) e.substringAfter('/') else e } }
    .map { if ('/' in it) it.substringBeforeLast('/').replace('/', '.') else "" }.toSortedSet()

/** The problems of one jar: one per unclassified package. */
fun unclassifiedPackageProblems(label: String, jar: File, rules: List<PackageRule>): List<String> =
    packagesOf(jar).filter { classifyPackage(rules, it) == "unclassified" }
        .map { "$label: the package '${it.ifEmpty { "(default package)" }}' is not classified in package-classification.txt (public or internal?)" }

val packageClassificationFile = layout.projectDirectory.file("package-classification.txt")

val verifyPackageClassification by tasks.registering {
    description = "Every package in a published jar is classified (public or internal) in package-classification.txt."
    dependsOn(verifyStagedRepository)
    inputs.file(packageClassificationFile)
    doLast {
        val rules = parsePackageRules(packageClassificationFile.asFile.readLines())
        if (rules.none { !it.internal } || rules.none { it.internal }) throw GradleException("package-classification.txt designates no public or no internal package")
        val problems = mutableListOf<String>()
        for (id in artifactIds) {
            // The sidecar jars hold executables, not classes; the same check holds them to that.
            for (s in staged(id).filter { it.type == "jar" && it.suffix == "" && it.classifier != "sources" && it.classifier != "javadoc" }) {
                problems += unclassifiedPackageProblems(s.file.name, s.file, rules)
            }
        }
        fail(problems, "a published jar contains a package that nobody classified")
    }
}

// The check is only worth having if it bites: fixture jars, built here, one clean and several with a
// deliberately unclassified package, must be judged as expected. No network, nothing from the staging repository.
val verifyPackageClassificationBites by tasks.registering {
    description = "Negative test of the package classification check, on fixture jars with a deliberately unclassified package."
    inputs.file(packageClassificationFile)
    doLast {
        val rules = parsePackageRules(packageClassificationFile.asFile.readLines())
        val k = "studio/goodlabs/kafka/kestrel/"
        fun jar(name: String, vararg classes: String): File {
            val f = File(temporaryDir, name)
            java.util.zip.ZipOutputStream(f.outputStream()).use { z ->
                classes.forEach { c -> z.putNextEntry(java.util.zip.ZipEntry(c)); z.write(byteArrayOf(0)); z.closeEntry() }
            }
            return f
        }
        val clean = jar("clean.jar", k + "domain/event/A.class", k + "application/port/out/B.class", k + "bootstrap/C.class",
            k + "adapters/grpc/D.class", k + "adapters/grpc/internal/launcher/E.class", k + "adapters/grpc/wire/F.class",
            k + "application/service/G.class", "META-INF/versions/21/" + k + "domain/scenario/H.class", "META-INF/MANIFEST.MF", "module-info.class")
        val expectations = mapOf(
            "an unknown package" to (jar("unknown.jar", k + "domain/event/A.class", k + "surprise/Oops.class") to "studio.goodlabs.kafka.kestrel.surprise"),
            "a package below an exactly designated one" to (jar("below.jar", k + "bootstrap/sub/Oops.class") to "studio.goodlabs.kafka.kestrel.bootstrap.sub"),
            "a class outside the namespace" to (jar("foreign.jar", "com/example/Oops.class") to "com.example"),
            "a class in the default package" to (jar("default.jar", "Oops.class") to "(default package)"),
            "a versioned copy of an unclassified package" to (jar("versioned.jar", "META-INF/versions/11/" + k + "surprise/Oops.class") to "studio.goodlabs.kafka.kestrel.surprise"),
        )
        val problems = mutableListOf<String>()
        unclassifiedPackageProblems("clean.jar", clean, rules).forEach { problems += "the clean fixture was refused: $it" }
        for ((what, fixture) in expectations) {
            val found = unclassifiedPackageProblems(fixture.first.name, fixture.first, rules)
            if (found.size != 1 || !found.single().contains("'${fixture.second}'")) problems += "$what was not reported as exactly '${fixture.second}': $found"
        }
        // The matcher's semantics, which the architecture tests (ArchUnit's matcher) must agree with.
        val sample = parsePackageRules(listOf("public-consumer a.b..", "public-spi a.c", "internal ..internal..", "internal ..x.y.."))
        for ((pkg, kind) in listOf("a.b" to "public", "a.b.c" to "public", "a.c" to "public", "a.c.d" to "unclassified", "a.b.internal" to "internal",
            "internal" to "internal", "a.internal.z" to "internal", "q.x.y" to "internal", "q.x.y.z" to "internal", "q.x" to "unclassified", "ab" to "unclassified")) {
            if (classifyPackage(sample, pkg) != kind) problems += "classifying '$pkg' gave ${classifyPackage(sample, pkg)}, expected $kind"
        }
        fail(problems, "the package classification check does not do what it claims")
    }
}
val verifySidecarImportGraph by tasks.registering {
    description = "The sidecar executable is built from cmd/kestrel-kfake only; the spike must not be in its import graph."
    dependsOn(":kestrel-backends:kfake:generateGoWire")
    doLast {
        val proc = ProcessBuilder("go", "list", "-deps", "./cmd/kestrel-kfake")
            .directory(project(":kestrel-backends:kfake").projectDir).redirectErrorStream(true).start()
        val deps = proc.inputStream.bufferedReader().readLines()
        if (proc.waitFor() != 0) throw GradleException("go list failed:\n" + deps.joinToString("\n"))
        val spike = deps.filter { it.contains("/spike") }
        fail(spike, "the packaged sidecar imports the feasibility spike (#12)")
    }
}

val verifyVersionCoherence by tasks.registering {
    description = "One release version everywhere: version.txt, the POMs, the jars and the executable."
    dependsOn(verifyArtifactContents)
    // Everything is compared with releaseVersion by the tasks this depends on.
}

// ADR-0014, F: a project that is not part of this build and sees only what was staged opens a cluster
// through the public API, runs an unmodified Kafka client in another process and changes the cluster
// under it, with no Go on its PATH. It is the proof that the packaged artifacts are usable, not only
// the repository's own fixtures.
val acceptConsumer by tasks.registering(GradleBuild::class) {
    description = "Runs the consumer acceptance project against the staged artifacts."
    group = "verification"
    dependsOn(verifyStagedRepository)
    dir = rootProject.file("kestrel-consumer-acceptance")
    this.tasks = listOf("cleanTest", "test")
    startParameter.projectProperties = mapOf(
        "kestrel.version" to releaseVersion,
        "kestrel.staging" to stagingRepo.get().asFile.absolutePath,
    )
}

// ---- pinned consumption (ADR-0008 F, #122) -------------------------------------------------------------
//
// A pin is a version plus the SHA-256 of ONE archive of the staged repository, with a manifest that records the
// source revision, the platforms covered and the checksum of every file in it. It is made from the repository
// that the checks above verified, locally; nothing here tags, releases or deploys, and a pin is not a release
// (a release is made by the release workflow, which verifies its inputs and the distribution again).
//
//   ./gradlew :kestrel-dist:pinnedArchive -Pkestrel.version=<fixed version>      build/pinned/kestrel-pinned-<version>.tar.gz (+ .sha256, .manifest.properties)
//   ./gradlew :kestrel-dist:acceptPinnedConsumption                              the consumer acceptance, resolving only from the pin

val pinDir = rootProject.layout.buildDirectory.dir("pinned")
val pinMetadataDir = pinDir.map { it.dir("metadata") }
val pinArchiveName = "kestrel-pinned-$releaseVersion.tar.gz"
val pinScript = rootProject.file("kestrel-consumer-acceptance/pin/kestrel-pin.sh")
// `bash` is Git Bash or the system bash; on Windows a WSL bash may come first on the PATH, so it can be named.
val pinBash = providers.gradleProperty("kestrel.pin.bash").getOrElse("bash")

// The remote host (ADR-0017, B1) is NOT one of the published artifacts: it has no verification entry here yet (ADR-0008).
// A pin is not a release, so it may carry the host, as a self-contained jar, for a consumer that is not a JVM project (a
// Go test starts it as a child process). It is staged beside the staging repository, never in it, so nothing here
// publishes or verifies it as a release artifact, and the pin manifest says it is unpublished.
val hostPinDir = rootProject.layout.buildDirectory.dir("host-pin")
val stageHostForPin by tasks.registering(Sync::class) {
    description = "Stages the self-contained host jar for the pin (never for publication)."
    dependsOn(":kestrel-host:hostAllJar")
    // The sync root is the whole host-pin directory, not this version's folder: a Sync removes what its destination holds and the
    // copy does not name, so the host jars of every earlier build in this checkout leave with it. Synced into the version's folder
    // alone they stayed, and a pin carried every version ever built there (found 2026-11-25: two builds of one revision, one
    // 355 MB with pins 2 to 13 inside, one with pin 13 inside).
    from(project(":kestrel-host").layout.buildDirectory.file("libs/kestrel-host-$releaseVersion-all.jar")) {
        into("studio/goodlabs/kafka/kestrel/kestrel-host/$releaseVersion")
    }
    // The generated Go bindings of kestrel.remote.v1 as the Go module they are (remotev1/go.mod), so a Go consumer takes them from the pin
    // and neither generates them nor reads the repository (#525 S11). Committed generated sources, kept current by checkRemoteBindings.
    from(rootProject.layout.projectDirectory.dir("kestrel-tests/remote-go/remotev1")) {
        into("studio/goodlabs/kafka/kestrel/kestrel-remote-go-bindings/$releaseVersion/remotev1")
    }
    // The reusable binding session machinery (session, journal, reconnection, cleanup) as the Go module it is: version-aligned support for a Go consumer
    // that binds its own implementation, extracted from the reference binding and kept apart from any product. Sources only (its own tests stay in the
    // repository), and without the `replace` that points its requirement at this checkout: a consumer points it at the copy of the same pin.
    from(rootProject.layout.projectDirectory.dir("kestrel-tests/remote-go/bindingsession")) {
        include("go.mod", "go.sum", "README.md", "*.go")
        exclude("*_test.go")
        into("studio/goodlabs/kafka/kestrel/kestrel-remote-go-binding-session/$releaseVersion/bindingsession")
        filesMatching("go.mod") { filter { line -> if (line.startsWith("replace ")) null else line } }
    }
    // The runnable host distribution (kestrel-host-<version>.zip) beside the host jar; it needs the staging repository, so it is built after the checks.
    from(tasks.named("hostDistribution")) {
        into("studio/goodlabs/kafka/kestrel/kestrel-host/$releaseVersion")
    }
    into(hostPinDir)
}

fun gitOutput(vararg args: String): String {
    val process = ProcessBuilder(listOf("git") + args).directory(rootProject.projectDir).redirectErrorStream(true).start()
    val text = process.inputStream.readBytes().toString(Charsets.UTF_8).trim()
    if (process.waitFor() != 0) throw GradleException("git ${args.joinToString(" ")} failed: $text")
    return text
}

/** Everything a pin verifies except the pinned consumption itself, which needs the archive. */
val verifiedForPinning by tasks.registering {
    description = "What the pin depends on: the checks of verifyDistribution that do not consume the pin."
    dependsOn(verifyVersionCoherence, verifyPackageClassification, verifyPackageClassificationBites, verifySidecarImportGraph, verifyReproducibleSidecar, acceptConsumer, ":kestrel-host:verifyHostLegalMerge", ":kestrel-dist:kestrel-backend-kfake-sidecar:verifySidecarNoticeGateBites")
}

/**
 * The runnable host distribution (#525, S11, 13.3 item 1): the jars of lib/ (the self-contained host jar, the core, the kfake backend and the
 * sidecar jar of every packaged platform, all as the verified staging repository holds them), `bin/kestrel-host` and the project's legal
 * files. Like the host jar it is not a Maven artifact and travels only in a pin; `acceptPinnedHostLauncher` launches it from the pin.
 */
val hostDistribution by tasks.registering(Zip::class) {
    description = "Assembles kestrel-host-<version>.zip: lib/*.jar and bin/kestrel-host."
    dependsOn(verifiedForPinning, ":kestrel-host:hostAllJar")
    archiveFileName.set("kestrel-host-$releaseVersion.zip")
    destinationDirectory.set(layout.buildDirectory.dir("host-distribution"))
    isPreserveFileTimestamps = false
    isReproducibleFileOrder = true
    filePermissions { unix("rw-r--r--") }
    dirPermissions { unix("rwxr-xr-x") }
    into("lib") {
        from(project(":kestrel-host").layout.buildDirectory.file("libs/kestrel-host-$releaseVersion-all.jar"))
        // Resolved when the task runs: while the task graph is built the staging repository may not exist yet, and a missing jar is then no element, not an error.
        for (id in listOf(core, backend)) from(java.util.concurrent.Callable { listOfNotNull(staged(id).singleOrNull { it.type == "jar" && it.suffix == "" && it.classifier == "" }?.file) }) { rename { "$id-$releaseVersion.jar" } }
        for (p in platforms) from(java.util.concurrent.Callable { listOfNotNull(staged(sidecar).singleOrNull { it.type == "jar" && it.suffix == "" && it.classifier == p }?.file) }) { rename { "$sidecar-$releaseVersion-$p.jar" } }
    }
    into("bin") {
        from(layout.projectDirectory.file("host-launcher/kestrel-host"))
        filePermissions { unix("rwxr-xr-x") }
    }
    from(rootProject.layout.projectDirectory.files("LICENSE", "NOTICE", "THIRD_PARTY.md"))
}

/**
 * What makes two builds of one revision differ: the `<lastUpdated>` of every `maven-metadata.xml` the publication writes is the time it
 * was written (and so are its four checksum files), and nothing else of the staging repository is. A pin is identified by its checksum,
 * so the time is fixed to the commit time of the revision, and the checksum files are written again to match (investigated 2026-11-25,
 * pin 13 built twice: the only differing files were these).
 */
val normalizeStagingMetadata by tasks.registering {
    description = "Fixes the publication time of the staging repository's maven-metadata.xml to the revision's commit time, so a pin is byte-reproducible."
    dependsOn(verifiedForPinning)
    doLast {
        val committed = java.time.Instant.ofEpochSecond(gitOutput("show", "-s", "--format=%ct", "HEAD").toLong())
        val stamp = java.time.format.DateTimeFormatter.ofPattern("yyyyMMddHHmmss").withZone(java.time.ZoneOffset.UTC).format(committed)
        val digests = mapOf("md5" to "MD5", "sha1" to "SHA-1", "sha256" to "SHA-256", "sha512" to "SHA-512")
        stagingRepo.get().asFile.walkTopDown().filter { it.isFile && it.name == "maven-metadata.xml" }.forEach { metadata ->
            val text = metadata.readText().replace(Regex("<lastUpdated>\\d+</lastUpdated>"), "<lastUpdated>$stamp</lastUpdated>")
            metadata.writeText(text)
            val bytes = metadata.readBytes()
            digests.forEach { (suffix, algorithm) ->
                File(metadata.parentFile, "${metadata.name}.$suffix").writeText(
                    MessageDigest.getInstance(algorithm).digest(bytes).joinToString("") { "%02x".format(it) },
                )
            }
        }
    }
}

val writePinManifest by tasks.registering {
    description = "Writes the manifest of a pin: version, source revision, platforms and the checksum of every staged file."
    dependsOn(verifiedForPinning, stageHostForPin, normalizeStagingMetadata)
    doLast {
        val revision = gitOutput("rev-parse", "HEAD")
        val dirty = gitOutput("status", "--porcelain").isNotEmpty()
        if (dirty && !providers.gradleProperty("kestrel.pin.allowDirty").isPresent) {
            throw GradleException("the working tree has uncommitted changes, so no revision describes these artifacts: commit first (or -Pkestrel.pin.allowDirty for a local experiment, never for a pin)")
        }
        val root = stagingRepo.get().asFile
        val packaged = platforms.filter { p -> staged(sidecar).any { it.type == "jar" && it.suffix == "" && it.classifier == p } }
        val missing = platforms - packaged.toSet()
        if (missing.isNotEmpty()) throw GradleException("the staging repository has no sidecar jar for $missing")
        val hostRoot = hostPinDir.get().asFile
        val sums = (root.walkTopDown().filter { it.isFile }.map { it.relativeTo(root).invariantSeparatorsPath to File(root, it.relativeTo(root).path) } +
            hostRoot.walkTopDown().filter { it.isFile }.map { it.relativeTo(hostRoot).invariantSeparatorsPath to it })
            .sortedBy { it.first }
            .map { (path, file) -> "${sha256(file)}  repo/$path" }.toList()
        val out = pinMetadataDir.get().asFile
        out.deleteRecursively()
        out.mkdirs()
        File(out, "PIN-FILES.sha256").writeText(sums.joinToString("\n", postfix = "\n"))
        File(out, "PIN-MANIFEST.properties").writeText(
            """
            |# A KESTREL pin (ADR-0008 F, #122). Not a release: no tag, no release.
            |format=1
            |version=$releaseVersion
            |source.revision=$revision
            |source.dirty=$dirty
            |java.minimum=${providers.gradleProperty("kestrel.javaRelease").get()}
            |artifacts=${artifactIds.joinToString(",")}
            |unpublished=kestrel-host-all,kestrel-remote-go-bindings,kestrel-remote-go-binding-session
            |host.distribution=kestrel-host-$releaseVersion.zip
            |platforms.packaged=${packaged.joinToString(",")}
            |platforms.exercised-by-ci=linux-amd64
            |files=${sums.size}
            |""".trimMargin(),
        )
    }
}

/** The payload of a pin: the staged repository, the host jar and the manifest, in one reproducible archive layout. */
fun Tar.pinPayload(staging: Any) {
    archiveFileName.set(pinArchiveName)
    compression = Compression.GZIP
    isPreserveFileTimestamps = false
    isReproducibleFileOrder = true
    filePermissions { unix("rw-r--r--") }
    dirPermissions { unix("rwxr-xr-x") }
    from(staging) {
        into("repo")
    }
    from(hostPinDir) { into("repo") }
    from(pinMetadataDir)
    // The project's own legal files travel at the root of the archive, beside the manifest.
    from(rootProject.layout.projectDirectory.files("LICENSE", "NOTICE", "THIRD_PARTY.md"))
}

val pinnedArchive by tasks.registering(Tar::class) {
    description = "Archives the verified staging repository with its manifest: the one file a consumer pins by version and SHA-256."
    group = "distribution"
    dependsOn(writePinManifest)
    destinationDirectory.set(pinDir)
    pinPayload(stagingRepo)
    doLast {
        val archive = archiveFile.get().asFile
        val sum = sha256(archive)
        File(archive.parentFile, "$pinArchiveName.sha256").writeText("$sum  $pinArchiveName\n")
        File(archive.parentFile, "kestrel-pinned-$releaseVersion.manifest.properties").writeText(
            File(pinMetadataDir.get().asFile, "PIN-MANIFEST.properties").readText() + "archive=$pinArchiveName\narchive.sha256=$sum\n",
        )
        println("pin: version=$releaseVersion sha256=$sum")
    }
}

/** The names of the entries of a ustar tar.gz (names, prefixes and sizes only: all the legal-metadata check needs). */
fun tarEntryNames(archive: File): List<String> {
    val names = mutableListOf<String>()
    java.util.zip.GZIPInputStream(archive.inputStream().buffered()).use { gz ->
        val header = ByteArray(512)
        var paxPath: String? = null // a path too long for ustar travels in a GNU long-name or pax extended header that precedes its entry
        while (true) {
            if (gz.readNBytes(header, 0, 512) < 512) break
            if (header.all { it == 0.toByte() }) break
            fun field(from: Int, len: Int) = String(header, from, len, Charsets.UTF_8).substringBefore('\u0000')
            val size = field(124, 12).trim().ifEmpty { "0" }.toLong(8)
            val padded = (size + 511) / 512 * 512
            if (header[156].toInt().toChar() == 'L') { // GNU long name: the path of the next entry is the data of this one
                paxPath = String(gz.readNBytes(padded.toInt()), Charsets.UTF_8).substringBefore('\u0000')
                continue
            }
            if (header[156].toInt().toChar() == 'x') {
                val body = gz.readNBytes(padded.toInt())
                paxPath = String(body, 0, size.toInt(), Charsets.UTF_8).lines().firstOrNull { it.substringAfter(' ').startsWith("path=") }?.substringAfter("path=")
                continue
            }
            val prefix = field(345, 155)
            names += paxPath ?: ((if (prefix.isEmpty()) "" else "$prefix/") + field(0, 100))
            paxPath = null
            var skip = padded
            while (skip > 0) { val n = gz.skip(skip); if (n <= 0) break; skip -= n }
        }
    }
    return names
}

val verifyPinLegalMetadata by tasks.registering {
    description = "Checks that the pinned archive and the host jar it carries preserve the legal metadata of what they redistribute."
    group = "verification"
    dependsOn(pinnedArchive)
    doLast {
        val problems = mutableListOf<String>()
        val archive = pinnedArchive.get().archiveFile.get().asFile
        val names = tarEntryNames(archive).map { it.removePrefix("./") }.toSet()
        for (f in listOf("LICENSE", "NOTICE", "THIRD_PARTY.md")) if (f !in names) problems += "${archive.name} has no $f at its root"
        // The Go bindings module travels whole: its module file, its sums and both generated sources, each carrying the project's header.
        val bindings = "repo/studio/goodlabs/kafka/kestrel/kestrel-remote-go-bindings/$releaseVersion/remotev1/"
        for (f in listOf("go.mod", "go.sum", "remote.pb.go", "remote_grpc.pb.go")) if (bindings + f !in names) problems += "${archive.name} has no Go bindings file $bindings$f"
        // The binding session support module travels whole too (sources, module file, sums and its README), and its module file carries no replace of a checkout.
        val session = "repo/studio/goodlabs/kafka/kestrel/kestrel-remote-go-binding-session/$releaseVersion/bindingsession/"
        for (f in listOf("go.mod", "go.sum", "README.md", "session.go", "journal.go")) if (session + f !in names) problems += "${archive.name} has no binding session file $session$f"
        if (names.any { it.startsWith(session) && it.endsWith("_test.go") }) problems += "${archive.name} carries a test of the binding session module: only its sources travel"
        // The host jar is the one third-party-bearing Java archive of a pin: its dependencies' notices are kept per dependency.
        val hostJar = File(hostPinDir.get().asFile, "studio/goodlabs/kafka/kestrel/kestrel-host/$releaseVersion/kestrel-host-$releaseVersion-all.jar")
        if (!hostJar.isFile) {
            problems += "the pin carries no host jar at ${hostJar.path}"
        } else {
            val inside = entries(hostJar).toSet()
            for (f in listOf("META-INF/LICENSE", "META-INF/NOTICE")) if (f !in inside) problems += "${hostJar.name} has no $f of the project"
            val index = "META-INF/kestrel/third-party/host-dependencies.txt"
            if (index !in inside) {
                problems += "${hostJar.name} has no $index"
            } else {
                val dependencies = String(entryBytes(hostJar, index)).lines().filter { it.isNotBlank() && !it.startsWith("#") }
                for (needed in listOf("io.grpc-grpc-api-", "com.google.protobuf-protobuf-java-", "io.grpc-grpc-netty-shaded-", "com.google.guava-guava-")) {
                    if (dependencies.none { it.startsWith(needed) }) problems += "$index does not list $needed*, which the host jar bundles"
                }
                for (d in dependencies) {
                    val dir = "META-INF/licenses/$d/"
                    val files = inside.filter { it.startsWith(dir) && !it.endsWith("/") }
                    if (files.none { f -> f.removePrefix(dir).let { r -> r.substringAfterLast('/').uppercase().let { n -> n.startsWith("LICENSE") || n.startsWith("LICENCE") || n.startsWith("COPYING") } || r.startsWith("license/") || r.startsWith("licenses/") } }) {
                        problems += "${hostJar.name} preserves no licence text of $d under $dir"
                    }
                }
            }
        }
        fail(problems, "the pin does not preserve the legal metadata of what it redistributes")
    }
}

val consumePin by tasks.registering(Exec::class) {
    description = "What a consuming CI job does first: obtain KESTREL by version and SHA-256 from the archive, with the pin script."
    dependsOn(pinnedArchive)
    doFirst {
        val into = pinDir.get().dir("consumed").asFile
        into.deleteRecursively()
        val sum = File(pinDir.get().asFile, "$pinArchiveName.sha256").readText().substringBefore(" ")
        val command = mutableListOf(pinBash, pinScript.invariantSeparatorsPath, "consume", "--archive", File(pinDir.get().asFile, pinArchiveName).invariantSeparatorsPath,
            "--version", releaseVersion, "--sha256", sum, "--into", into.invariantSeparatorsPath)
        if (isSnapshot) command += "--allow-snapshot"
        commandLine(command)
    }
}

// The consumer acceptance project is a build of its own (acceptConsumer already includes it once, and one build
// cannot include it twice), so the pinned run starts it the way a consumer's job does: with its own wrapper
// invocation, handed the pin and the repository the script verified, and nothing else.
val acceptPinnedConsumption by tasks.registering(Exec::class) {
    description = "Runs the consumer acceptance project resolving KESTREL only from the verified pin, and the pin failure scenarios."
    group = "verification"
    dependsOn(consumePin)
    workingDir = rootProject.projectDir
    doFirst {
        val sum = File(pinDir.get().asFile, "$pinArchiveName.sha256").readText().substringBefore(" ")
        val wrapper = listOf(pinBash, "./gradlew") // the repository ships the shell wrapper only, and the pin script needs bash anyway
        commandLine(
            wrapper + listOf(
                "-p", "kestrel-consumer-acceptance", "--console=plain", "cleanTest", "test",
                "--tests", "example.consumer.PinnedConsumptionTest", "--tests", "example.consumer.PackagedScenarioTest", "--tests", "example.consumer.PackagedLostAcknowledgementTest", "--tests", "example.consumer.PackagedCatalogueTest", "--tests", "example.consumer.PackagedManagedCatalogueTest", "--tests", "example.consumer.PackagedManagedQualificationTest",
                // The consumer workflows W1 to W12 of the consolidation plan (14.1): every one of them runs from the pin, not only from the staging repository.
                "--tests", "example.consumer.workflows.*",
                "-Pkestrel.version=$releaseVersion",
                // The exhaustive packaged qualification inventory runs here, from the pin, and nowhere else (acceptConsumer excludes it).
                "-Pkestrel.qualification.packaged=true",
                "-Pkestrel.staging=${pinDir.get().dir("consumed/repo").asFile.invariantSeparatorsPath}",
                "-Pkestrel.pin.script=${pinScript.invariantSeparatorsPath}",
                "-Pkestrel.pin.bash=$pinBash",
                "-Pkestrel.pin.archive=${File(pinDir.get().asFile, pinArchiveName).invariantSeparatorsPath}",
                "-Pkestrel.pin.sha256=$sum",
                "-Pkestrel.pin.version=$releaseVersion",
                "-Pkestrel.pin.verified=true",
            ),
        )
    }
    // A workflow of the pinned suite that did not run, or ran nothing, or was skipped, is a failed acceptance: the files of the
    // workflows package are the list, so a workflow added there is held to this without an edit here.
    doLast {
        val sources = rootProject.file("kestrel-consumer-acceptance/src/test/java/example/consumer/workflows")
        val results = rootProject.file("kestrel-consumer-acceptance/build/test-results/test")
        val problems = mutableListOf<String>()
        for (source in sources.listFiles().orEmpty().filter { it.name.endsWith("WorkflowTest.java") }.sortedBy { it.name }) {
            val name = source.name.removeSuffix(".java")
            val report = File(results, "TEST-example.consumer.workflows.$name.xml")
            if (!report.isFile) {
                problems += "$name has no result: the pinned run did not execute it"
                continue
            }
            val suite = DocumentBuilderFactory.newInstance().newDocumentBuilder().parse(report)
            if ((xpath(suite, "/testsuite/@tests").toIntOrNull() ?: 0) == 0) problems += "$name ran no test"
            if ((xpath(suite, "/testsuite/@skipped").toIntOrNull() ?: 0) != 0) problems += "$name skipped ${xpath(suite, "/testsuite/@skipped")} test(s)"
        }
        if (!File(results, "TEST-example.consumer.workflows.PinnedWorkflowSuiteTest.xml").isFile) problems += "PinnedWorkflowSuiteTest has no result"
        fail(problems, "the pinned consumer workflows were not all run")
    }
}

/**
 * Points the Go tests of [this] task at the host of the verified pin: the host is started as a child process from the self-contained
 * host jar, kestrel-core, the backend and the sidecar jar of this platform, all from the repository the pin script verified, with
 * every directory that holds `go` taken off the child's PATH and the temporary directory [tmp] (emptied here) that nobody has used,
 * so the sidecar can only come from the pinned artifact.
 */
fun Exec.pinnedHostEnvironment(tmp: File, withManagedExecutor: Boolean = false) {
    val repo = pinDir.get().dir("consumed/repo").asFile
    val base = File(repo, mavenGroup.replace('.', '/'))
    // A snapshot is staged under a timestamp, so the jar is found by its shape, as the staging checks do.
    fun jar(id: String, classifier: String = ""): File {
        val dir = File(base, "$id/$releaseVersion")
        val version = if (isSnapshot) Regex.escape(releaseVersion.removeSuffix("-SNAPSHOT") + "-") + "\\d{8}\\.\\d{6}-\\d+" else Regex.escape(releaseVersion)
        val shape = Regex("^" + Regex.escape("$id-") + version + (if (classifier.isEmpty()) "" else Regex.escape("-$classifier")) + "\\.jar$")
        return dir.listFiles().orEmpty().singleOrNull { shape.matches(it.name) }
            ?: throw GradleException("the verified pin has no $id jar${if (classifier.isEmpty()) "" else " ($classifier)"} in $dir")
    }
    val os = System.getProperty("os.name").lowercase()
    val arch = if (System.getProperty("os.arch").lowercase() in listOf("aarch64", "arm64")) "arm64" else "amd64"
    val platform = (if (os.contains("win")) "windows" else if (os.contains("mac")) "darwin" else "linux") + "-" + arch
    val classpath = listOf(
        File(base, "kestrel-host/$releaseVersion/kestrel-host-$releaseVersion-all.jar").also {
            if (!it.isFile) throw GradleException("the verified pin carries no host jar: $it")
        },
        jar(core), jar(backend), jar(sidecar, platform),
    ) + if (withManagedExecutor) {
        // The documented installation of the optional managed executor (#344): its jar from the pin and the Kafka client with its own
        // dependencies, which the executor declares and the consumer resolves from their repository. The host loads the provider the
        // operator names with --managed-executor from this classpath, and nothing else is added.
        listOf(jar(kafkaActors)) + pinnedKafkaClient.files
    } else {
        emptyList()
    }
    tmp.deleteRecursively()
    tmp.mkdirs()
    val pathKey = System.getenv().keys.firstOrNull { it.equals("PATH", ignoreCase = true) } ?: "PATH"
    val withoutGo = (System.getenv(pathKey) ?: "").split(File.pathSeparator)
        .filter { dir -> dir.isNotEmpty() && !File(dir, "go").exists() && !File(dir, "go.exe").exists() }
        .joinToString(File.pathSeparator)
    environment("KESTREL_JAVA", File(System.getProperty("java.home"), if (os.contains("win")) "bin/java.exe" else "bin/java").absolutePath)
    environment("KESTREL_HOST_CLASSPATH", classpath.joinToString(File.pathSeparator) { it.absolutePath })
    environment("KESTREL_HOST_PATH", withoutGo)
    environment("KESTREL_HOST_TMPDIR", tmp.absolutePath)
    environment.remove("KESTREL_SIDECAR_EXECUTABLE")
}

/** The Kafka client the managed executor declares and a remote consumer resolves from their own repository (never from this build). */
val pinnedKafkaClient by configurations.creating {
    isCanBeConsumed = false
    isCanBeResolved = true
}
dependencies { pinnedKafkaClient(libs.kafka.clients) }

/** The packaged sidecar can only have been extracted from the pinned sidecar jar into the directory nobody used. */
fun requireSidecarFromPin(tmp: File) {
    val filled = tmp.walkTopDown().any { it.isFile && it.name.startsWith("kestrel-kfake") }
    if (!filled) throw GradleException("the sidecar was not extracted from the pinned artifact into $tmp: the run did not exercise the pin")
}

// B1 (#54, G4): the Go suite of the shared consumer contract, run against the host from the PINNED artifacts only. The Go toolchain
// runs the test itself and builds nothing of KESTREL.
val acceptPinnedRemote by tasks.registering(Exec::class) {
    description = "Runs the Go consumer-contract suite and the consumer workflows against the host launched from the verified pin."
    group = "verification"
    dependsOn(consumePin)
    workingDir = rootProject.file("kestrel-tests/remote-go")
    val scratch = rootProject.layout.buildDirectory.dir("remote-pinned")
    doFirst {
        pinnedHostEnvironment(scratch.get().asFile)
        // The tests of the package share one host and run in parallel, but this run shares its machine with the rest of
        // verifyDistribution (the cross-compiles, the nested consumer builds, the pin), so its parallelism is bounded and does not
        // follow the processor count as go test's default does: starved of CPU, a producer's 30 second deadline fails a test that
        // is correct. -Pkestrel.goParallel raises it, as it does for :kestrel-tests:remote-go:goTest.
        val parallel = providers.gradleProperty("kestrel.goParallel").orElse("2").get()
        // The workflows run beside the contract rows: W2r and W2x bind a real franz-go product to catalogue experiments through the pin's host (#525, S7b).
        commandLine("go", "test", "-count=1", "-parallel", parallel, "./conformance/...", "./workflows/...")
    }
    doLast { requireSidecarFromPin(scratch.get().asFile) }
}

// #344: the managed workload from a remote consumer's side, against a host that installs the optional executor from the pin (its jar and
// the Kafka client on the host classpath, the provider named with --managed-executor): a catalogue scenario runs with no Go workload.
val acceptPinnedRemoteManaged by tasks.registering(Exec::class) {
    description = "Runs the Go managed-execution test against a host that installs the executor from the verified pin."
    group = "verification"
    dependsOn(consumePin)
    workingDir = rootProject.file("kestrel-tests/remote-go")
    val scratch = rootProject.layout.buildDirectory.dir("remote-pinned-managed")
    doFirst {
        pinnedHostEnvironment(scratch.get().asFile, withManagedExecutor = true)
        commandLine("go", "test", "-count=1", "-timeout", "40m", "-tags", "managed", "-run", "TestManaged_|TestWorkflowManaged_", "-p", "1", "./conformance/", "./workflows/")
    }
    doLast { requireSidecarFromPin(scratch.get().asFile) }
}

// #267: the remote quickstart of the documentation, run as a stranger would run it. The fixture is a Go module of its own in a
// directory outside the KESTREL module: the committed bindings copied in under the consumer's own module path, the scenario
// definition and the quickstart test file copied as they are (only their import of the bindings is renamed, which is the one edit
// the quickstart page tells a reader to make), and the pin's host. Nothing in it resolves through the KESTREL Go module.
val acceptPinnedRemoteConsumer by tasks.registering(Exec::class) {
    description = "Runs the documented remote quickstart from an isolated Go module against the host launched from the verified pin."
    group = "verification"
    dependsOn(consumePin)
    val source = rootProject.file("kestrel-tests/remote-go")
    val fixture = rootProject.layout.buildDirectory.dir("remote-consumer/module")
    val scratch = rootProject.layout.buildDirectory.dir("remote-consumer/tmp")
    doFirst {
        val kestrelModule = "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go"
        val consumerModule = "example.com/remoteconsumer"
        val out = fixture.get().asFile
        out.deleteRecursively()
        File(out, "quickstart").mkdirs()
        File(pinDir.get().asFile, "consumed/repo/studio/goodlabs/kafka/kestrel/kestrel-remote-go-bindings/$releaseVersion/remotev1").also {
            if (!it.isDirectory) throw GradleException("the verified pin carries no Go bindings module: $it")
        }.copyRecursively(File(out, "remotev1"))
        File(out, "remotev1/go.mod").let { it.writeText(it.readText().replace("$kestrelModule/remotev1", "$consumerModule/remotev1")) }
        // The binding session machinery comes from the pin as well, never from the repository: the product below imports this copy, and nothing else of
        // the session (no stream loop, no journal) exists in the fixture. The pin carries its sources only.
        File(pinDir.get().asFile, "consumed/repo/studio/goodlabs/kafka/kestrel/kestrel-remote-go-binding-session/$releaseVersion/bindingsession").also {
            if (!it.isDirectory) throw GradleException("the verified pin carries no Go binding session module: $it")
        }.copyRecursively(File(out, "bindingsession"))
        // Only the module path is the consumer's own: the sources and the module file are otherwise the pin's.
        for (file in File(out, "bindingsession").listFiles().orEmpty().filter { it.name == "go.mod" || it.name.endsWith(".go") }) {
            file.writeText(file.readText().replace("$kestrelModule/remotev1", "$consumerModule/remotev1").replace("$kestrelModule/bindingsession", "$consumerModule/bindingsession"))
        }
        // The consumer's own product: the reference order publisher (its Kafka client and its operations), without the session machinery it no longer holds.
        File(out, "product").mkdirs()
        for (file in File(source, "reference-binding").listFiles().orEmpty().filter { it.name.endsWith(".go") && !it.name.endsWith("_test.go") }) {
            File(out, "product/${file.name}").writeText(
                file.readText().replace("$kestrelModule/remotev1", "$consumerModule/remotev1").replace("$kestrelModule/bindingsession", "$consumerModule/bindingsession"),
            )
        }
        for (name in listOf("cross-client.textproto", "portable-record-recovery.textproto")) {
            File(source, "contracts/$name").copyTo(File(out, "contracts/$name"))
        }
        for (name in listOf("quickstart_test.go", "portable_recipe_test.go", "binding_quickstart_test.go")) {
            File(out, "quickstart/$name").writeText(
                File(source, "quickstart/$name").readText().replace("$kestrelModule/remotev1", "$consumerModule/remotev1")
                    .replace("$kestrelModule/bindingsession", "$consumerModule/bindingsession").replace("$kestrelModule/reference-binding", "$consumerModule/product"),
            )
        }
        File(out, "go.mod").writeText(File(source, "go.mod").readText().replace(kestrelModule, consumerModule))
        File(source, "go.sum").copyTo(File(out, "go.sum"))
        workingDir = out
        pinnedHostEnvironment(scratch.get().asFile)
        // The quickstart starts the host the way a reader does, with no knowledge of this build, so the unused temporary directory
        // reaches the host's JVM through the environment it inherits.
        environment("JAVA_TOOL_OPTIONS", "-Djava.io.tmpdir=${scratch.get().asFile.invariantSeparatorsPath}")
        commandLine("go", "test", "-count=1", "-run", "TestQuickstart", "./quickstart/...")
    }
    doLast { requireSidecarFromPin(scratch.get().asFile) }
}

/**
 * The host distribution of the pin, launched the way a remote consumer launches it (#525, S11, 13.3 item 1): the zip is taken out of the
 * pin the script verified, extracted, and its `bin/kestrel-host` is started with nothing but the Java launcher in the environment. It must
 * be executable in the archive, print `kestrel-host-ready` after the credential line, and exit 0 when its standard input closes.
 */
val acceptPinnedHostLauncher by tasks.registering {
    description = "Launches bin/kestrel-host from the host distribution zip of the verified pin: ready line, then a clean exit on stdin close."
    group = "verification"
    dependsOn(consumePin)
    val work = layout.buildDirectory.dir("host-launcher")
    doLast {
        val zip = File(pinDir.get().dir("consumed/repo").asFile, "studio/goodlabs/kafka/kestrel/kestrel-host/$releaseVersion/kestrel-host-$releaseVersion.zip")
        if (!zip.isFile) throw GradleException("the verified pin carries no host distribution: $zip")
        val into = work.get().asFile
        into.deleteRecursively()
        into.mkdirs()
        val modes = hashMapOf<String, Int>()
        java.io.RandomAccessFile(zip, "r").use { f ->
            // The unix mode of every entry lives in the high half of the external attributes of its central directory record.
            val tail = ByteArray(minOf(f.length(), 70_000L).toInt())
            f.seek(f.length() - tail.size)
            f.readFully(tail)
            val bb = java.nio.ByteBuffer.wrap(tail).order(java.nio.ByteOrder.LITTLE_ENDIAN)
            var eocd = tail.size - 22
            while (eocd >= 0 && bb.getInt(eocd) != 0x06054b50) eocd--
            if (eocd < 0) throw GradleException("${zip.name} has no end-of-central-directory record")
            var at = (bb.getInt(eocd + 16).toLong() and 0xffffffffL) - (f.length() - tail.size)
            repeat(bb.getShort(eocd + 10).toInt()) {
                val nameLength = bb.getShort(at.toInt() + 28).toInt() and 0xffff
                val extraLength = bb.getShort(at.toInt() + 30).toInt() and 0xffff
                val commentLength = bb.getShort(at.toInt() + 32).toInt() and 0xffff
                val name = String(tail, at.toInt() + 46, nameLength, Charsets.UTF_8)
                modes[name] = bb.getInt(at.toInt() + 38) ushr 16
                at += 46 + nameLength + extraLength + commentLength
            }
        }
        val problems = mutableListOf<String>()
        val inside = modes.keys
        if ("bin/kestrel-host" !in inside) problems += "${zip.name} has no bin/kestrel-host"
        else if ((modes.getValue("bin/kestrel-host") and 0b001_001_001) == 0) problems += "bin/kestrel-host is not executable in ${zip.name}"
        for (f in listOf("LICENSE", "NOTICE", "THIRD_PARTY.md")) if (f !in inside) problems += "${zip.name} has no $f at its root"
        val jars = inside.filter { it.startsWith("lib/") && it.endsWith(".jar") }
        for (needed in listOf("kestrel-host-$releaseVersion-all.jar", "kestrel-core-$releaseVersion.jar", "kestrel-backend-kfake-$releaseVersion.jar")) {
            if ("lib/$needed" !in jars) problems += "${zip.name} has no lib/$needed"
        }
        for (p in platforms) if (jars.none { it.contains("-$p.jar") }) problems += "${zip.name} has no sidecar jar for $p in lib/"
        fail(problems, "the host distribution is not what the pin promises")
        java.util.zip.ZipFile(zip).use { z ->
            for (e in z.entries().asSequence().filter { !it.isDirectory }) {
                val target = File(into, e.name).canonicalFile
                if (!target.path.startsWith(into.canonicalPath + File.separator)) throw GradleException("${zip.name} has an entry outside its root: ${e.name}")
                target.parentFile.mkdirs()
                z.getInputStream(e).use { input -> target.outputStream().use { input.copyTo(it) } }
            }
        }
        val launcher = File(into, "bin/kestrel-host")
        val os = System.getProperty("os.name").lowercase()
        val builder = ProcessBuilder(listOf(pinBash, launcher.invariantSeparatorsPath))
        builder.environment().apply {
            keys.filter { it.startsWith("KESTREL_") || it == "JAVA_HOME" }.toList().forEach { remove(it) }
            put("KESTREL_JAVA", File(System.getProperty("java.home"), if (os.contains("win")) "bin/java.exe" else "bin/java").absolutePath)
        }
        val process = builder.redirectError(ProcessBuilder.Redirect.INHERIT).start()
        val ready = java.util.concurrent.CompletableFuture<String>()
        Thread {
            try {
                process.inputStream.bufferedReader().useLines { lines ->
                    lines.forEach { line -> if (line.startsWith("kestrel-host-ready ")) ready.complete(line) }
                }
            } finally {
                ready.completeExceptionally(GradleException("the launcher closed its output without printing kestrel-host-ready"))
            }
        }.also { it.isDaemon = true }.start()
        try {
            process.outputStream.write(("sha-256:" + "0".repeat(64) + "\n").toByteArray())
            process.outputStream.flush()
            val line = try {
                ready.get(180, java.util.concurrent.TimeUnit.SECONDS)
            } catch (e: Exception) {
                throw GradleException("bin/kestrel-host did not print kestrel-host-ready: ${e.cause?.message ?: e}")
            }
            if (!Regex("kestrel-host-ready address=\\S+ instance=\\S+ protocol=kestrel\\.remote\\.v1").matches(line)) throw GradleException("unexpected ready line: $line")
            process.outputStream.close()
            if (!process.waitFor(60, java.util.concurrent.TimeUnit.SECONDS)) throw GradleException("bin/kestrel-host did not exit when its standard input closed")
            if (process.exitValue() != 0) throw GradleException("bin/kestrel-host exited with status ${process.exitValue()} after its standard input closed")
        } finally {
            if (process.isAlive) process.destroyForcibly()
        }
    }
}

val verifyDistribution by tasks.registering {
    description = "The dry run: publish to the local staging repository and verify everything."
    group = "verification"
    dependsOn(verifiedForPinning, verifyPinLegalMetadata, acceptPinnedConsumption, acceptPinnedHostLauncher, acceptPinnedRemote, acceptPinnedRemoteConsumer, acceptPinnedRemoteManaged)
    // The final integration gate (S22): every slice of the consolidation plan has green executable evidence, or the distribution is not verified.
    dependsOn(":kestrel-tests:simulator-conformance:verifySliceGate")
}

// ---- release inputs ------------------------------------------------------------------------------------

/**
 * The complete pinned distribution as a release asset: the archive `pinnedArchive` makes (the same format and contents as a development
 * pin, byte-reproducible), copied unchanged under the name a consumer fetches by tag, `kestrel-pinned-<version>.tar.gz` of `v<version>`.
 * Returns its line of SHA256SUMS.
 */
fun stagePinnedAsset(assets: File): String {
    val archive = pinnedArchive.get().archiveFile.get().asFile
    val staged = File(assets, pinArchiveName)
    archive.copyTo(staged, overwrite = true)
    return sha256(staged) + "  " + staged.name + "\n"
}

val releaseAssets by tasks.registering {
    description = "The files of the GitHub Release: the executables, the pinned distribution archive and SHA256SUMS."
    group = "release"
    dependsOn(verifyDistribution, pinnedArchive)
    doLast {
        val assets = File(releaseDir.get().asFile, "assets")
        assets.deleteRecursively()
        assets.mkdirs()
        val sidecarDir = rootProject.project(":kestrel-dist:$sidecar").layout.buildDirectory.dir("sidecar").get().asFile
        val sums = StringBuilder()
        for (p in platforms) {
            val ext = if (p.startsWith("windows")) ".exe" else ""
            val src = File(sidecarDir, "$p/kestrel-kfake$ext")
            val dst = File(assets, "kestrel-kfake-$releaseVersion-$p$ext")
            src.copyTo(dst)
            sums.append(sha256(dst)).append("  ").append(dst.name).append("\n")
        }
        sums.append(stagePinnedAsset(assets))
        File(assets, "SHA256SUMS").writeText(sums.toString())
    }
}

// The dry run of the archive asset, independent of a release (it runs for a development version): the asset is staged
// exactly as `releaseAssets` stages it, its line of SHA256SUMS must carry the checksum of the pin the archive task recorded, and the pin
// script must accept it by that checksum, as a consumer that fetched it from a release does. A copy with one byte changed must be refused
// under the same checksum. Nothing is published, tagged or uploaded.
val verifyReleasePinnedAsset by tasks.registering {
    description = "Dry run: the pinned distribution archive as a release asset, listed in SHA256SUMS and consumed by the pin script."
    group = "verification"
    dependsOn(pinnedArchive)
    doLast {
        val dry = File(releaseDir.get().asFile, "dry-run")
        dry.deleteRecursively()
        dry.mkdirs()
        val line = stagePinnedAsset(dry)
        File(dry, "SHA256SUMS").writeText(line)
        val asset = File(dry, pinArchiveName)
        val listed = File(dry, "SHA256SUMS").readLines().single { it.endsWith("  $pinArchiveName") }.substringBefore("  ")
        val recorded = File(pinDir.get().asFile, "$pinArchiveName.sha256").readText().substringBefore(" ")
        if (listed != recorded || sha256(asset) != recorded) {
            throw GradleException("the release asset $pinArchiveName is not the pinned archive: SHA256SUMS says $listed, the pin recorded $recorded, the file is ${sha256(asset)}")
        }
        fun consume(archive: File, into: File): Int {
            val command = mutableListOf(pinBash, pinScript.invariantSeparatorsPath, "consume", "--archive", archive.invariantSeparatorsPath,
                "--version", releaseVersion, "--sha256", listed, "--into", into.invariantSeparatorsPath)
            if (isSnapshot) command += "--allow-snapshot"
            return ProcessBuilder(command).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD).start().waitFor()
        }
        if (consume(asset, File(dry, "consumed")) != 0) throw GradleException("the pin script refused the release asset $pinArchiveName by its listed checksum")
        val damaged = File(dry, "damaged/$pinArchiveName")
        damaged.parentFile.mkdirs()
        asset.copyTo(damaged)
        RandomAccessFile(damaged, "rw").use { f ->
            val middle = f.length() / 2
            f.seek(middle)
            val b = f.read()
            f.seek(middle)
            f.write(b xor 1)
        }
        if (consume(damaged, File(dry, "damaged-consumed")) == 0) throw GradleException("the pin script accepted a damaged copy of the release asset: the checksum is not enforced")
        println("release asset: $pinArchiveName sha256=$listed (consumed by the pin script; a damaged copy is refused)")
    }
}
