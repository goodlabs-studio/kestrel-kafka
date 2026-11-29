// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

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
// checked in on the Java side).
plugins {
    alias(libs.plugins.protobuf)
}

sourceSets {
    main {
        proto {
            srcDir("../kestrel-protocol/src/main/proto")
            // Only the consumer API: the backend wire is compiled by the gRPC adapter.
            include("kestrel/remote/**")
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
            plugins {
                create("grpc")
            }
        }
    }
}

dependencies {
    api(project(":kestrel-application"))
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
val hostAllJar by tasks.registering {
    description = "Builds the host and its third-party runtime dependencies into one jar (for a pin; never published)."
    val hostJar = tasks.named<Jar>("jar")
    dependsOn(hostJar)
    val thirdParty = configurations.named("runtimeClasspath").map { classpath ->
        classpath.incoming
            .artifactView { componentFilter { it !is org.gradle.api.artifacts.component.ProjectComponentIdentifier } }
            .files
    }
    val out = layout.buildDirectory.file("libs/kestrel-host-${project.version}-all.jar")
    inputs.files(hostJar.map { it.archiveFile })
    inputs.files(thirdParty)
    outputs.file(out)
    doLast {
        val skipped = Regex("META-INF/[^/]+[.](SF|DSA|RSA|EC)")
        val services = linkedMapOf<String, LinkedHashSet<String>>()
        val seen = hashSetOf<String>()
        val jars = listOf(hostJar.get().archiveFile.get().asFile) + thirdParty.get().sortedBy { it.name }
        ZipOutputStream(out.get().asFile.outputStream().buffered()).use { zip ->
            fun entry(name: String): ZipEntry = ZipEntry(name).also { it.time = 0 }
            zip.putNextEntry(entry("META-INF/MANIFEST.MF"))
            zip.write(
                ("Manifest-Version: 1.0\r\nMain-Class: studio.goodlabs.kafka.kestrel.host.HostMain\r\nMulti-Release: true\r\n" +
                    "Implementation-Title: kestrel-host\r\nImplementation-Version: ${project.version}\r\n\r\n").toByteArray(),
            )
            zip.closeEntry()
            for (jar in jars) {
                ZipFile(jar).use { z ->
                    for (e in z.entries().asSequence()) {
                        val name = e.name
                        if (e.isDirectory || name == "META-INF/MANIFEST.MF" || name == "META-INF/INDEX.LIST" ||
                            skipped.matches(name) || name.endsWith("module-info.class")
                        ) continue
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
            for ((name, providers) in services.toSortedMap()) {
                zip.putNextEntry(entry(name))
                zip.write((providers.joinToString("\n") + "\n").toByteArray())
                zip.closeEntry()
            }
        }
    }
}
