// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// The published real Kafka backend (ADR-0021, #299): the provider `kafka`, its interposer and the external provisioner,
// merged from kestrel-backends/kafka-real. It needs no Docker and no container library; the managed provisioner is a separate
// artifact that adds them. Selected by name and options like any backend, so it is found with ServiceLoader on the classpath.
plugins {
    `maven-publish`
}

val kestrelDescription by extra("KESTREL real Apache Kafka backend: an interposer in front of a real cluster, with fault rules, observation and an independent witness listener. Needs no Docker; bring a cluster (external provisioner) or add kestrel-backend-kafka-managed.")
val merged = listOf(":kestrel-backends:kafka-real")
merged.forEach { evaluationDependsOn(it) }

dependencies {
    api(project(":kestrel-dist:kestrel-core"))
    // The interposer reads frames with the Kafka client's own protocol classes, so the client is what this artifact is built on.
    implementation(libs.kafka.clients)
    // Only to compile the Javadoc of the merged sources; never a dependency of the published artifact.
    compileOnly(project(":kestrel-backends:kafka-real"))
}

fun mainOf(path: String) = project(path).extensions.getByType<SourceSetContainer>()["main"]

tasks.jar {
    merged.forEach { dependsOn("$it:jar") }
    from({ merged.map { zipTree(project(it).tasks.named<Jar>("jar").get().archiveFile) } }) {
        exclude("META-INF/MANIFEST.MF")
    }
    duplicatesStrategy = DuplicatesStrategy.FAIL
}

val sourcesJar by tasks.registering(Jar::class) {
    archiveClassifier.set("sources")
    from(merged.map { mainOf(it).allSource })
    duplicatesStrategy = DuplicatesStrategy.FAIL
}

tasks.javadoc {
    source(merged.map { mainOf(it).allJava })
    classpath = files(merged.map { mainOf(it).compileClasspath }, merged.map { mainOf(it).output })
}

val javadocJar by tasks.registering(Jar::class) {
    archiveClassifier.set("javadoc")
    from(tasks.javadoc)
}

apply(from = rootProject.file("kestrel-dist/publishing.gradle.kts"))

configure<PublishingExtension> {
    publications {
        create<MavenPublication>("maven") {
            from(components["java"])
            artifact(sourcesJar)
            artifact(javadocJar)
        }
    }
}
