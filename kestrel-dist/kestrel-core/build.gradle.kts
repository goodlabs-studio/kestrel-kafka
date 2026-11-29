// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// kestrel-core (ADR-0008, B): the domain, the application, the composition root and the compatibility
// registry, assembled into ONE published jar. The internal Gradle modules keep their boundaries (and
// ArchUnit keeps checking them where they are); they are not published separately. There is no gRPC
// here: the transport belongs to the backend artifact.
plugins {
    `maven-publish`
}

val kestrelDescription by extra("KESTREL core: scenario model, outcomes, ports, the scenario runner and the Kafka compatibility model. Backend-independent and free of transport dependencies.")
val merged = listOf(
    ":kestrel-domain",
    ":kestrel-application",
    ":kestrel-bootstrap",
    ":kestrel-adapters:compatibility-registry",
)
merged.forEach { evaluationDependsOn(it) }

fun mainOf(path: String) = project(path).extensions.getByType<SourceSetContainer>()["main"]

tasks.jar {
    merged.forEach { dependsOn("$it:jar") }
    from({ merged.map { zipTree(project(it).tasks.named<Jar>("jar").get().archiveFile) } }) {
        exclude("META-INF/MANIFEST.MF")
    }
    // Two modules putting the same file in one jar would hide one of them.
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
