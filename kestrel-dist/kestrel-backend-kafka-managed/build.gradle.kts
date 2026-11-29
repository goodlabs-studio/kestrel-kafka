// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// The managed provisioner of the real Kafka backend (ADR-0021, #299): a pinned Apache Kafka broker in a container, with a
// witness listener, merged from kestrel-backends/kafka-real-managed. It is a separate artifact so that the backend and everything
// built on it never need Docker or a container library; adding this one makes the `managed` provisioner available, and the host
// that runs it needs a Docker daemon. No container type appears in a public signature.
plugins {
    `maven-publish`
}

val kestrelDescription by extra("KESTREL managed real Kafka cluster: starts a pinned Apache Kafka broker in a container for the kafka backend. Needs a Docker daemon.")
val merged = listOf(":kestrel-backends:kafka-real-managed")
merged.forEach { evaluationDependsOn(it) }

dependencies {
    api(project(":kestrel-dist:kestrel-backend-kafka"))
    implementation(libs.kafka.clients)
    implementation(libs.testcontainers)
    // Only to compile the Javadoc of the merged sources; never a dependency of the published artifact.
    compileOnly(project(":kestrel-backends:kafka-real-managed"))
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
