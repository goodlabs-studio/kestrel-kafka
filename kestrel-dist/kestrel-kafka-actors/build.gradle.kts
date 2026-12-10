// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// kestrel-kafka-actors (ADR-0008, #344): the optional managed workload executor, the provider apache-kafka-java-client, published as
// its own artifact so the Kafka client never reaches the core or a consumer that does not run managed catalogue scenarios. It brings
// kestrel-core and declares (does not bundle) kafka-clients, and chooses no backend. A consumer registers it explicitly
// (Kestrel.builder().actorExecutor(new KafkaActorExecutorProvider()), or --managed-executor on the remote host); nothing discovers it.
plugins {
    `maven-publish`
}

val kestrelDescription by extra("KESTREL managed Kafka actor executor: runs the workload of a catalogue scenario with the Apache Kafka Java client, so a consumer supplies no generic workload code. Optional; bring a backend and the Kafka client version it was qualified with.")
val merged = listOf(":kestrel-adapters:kafka-actors")
merged.forEach { evaluationDependsOn(it) }

dependencies {
    api(project(":kestrel-dist:kestrel-core"))
    // The executor speaks Kafka with the client and reads its protocol classes for the exact-wire operations, so the client is what
    // this artifact is built on; it is declared, never bundled, and the consumer's resolution decides the version.
    implementation(libs.kafka.clients)
    // Only to compile the Javadoc of the merged sources; never a dependency of the published artifact.
    compileOnly(project(":kestrel-adapters:kafka-actors"))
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
