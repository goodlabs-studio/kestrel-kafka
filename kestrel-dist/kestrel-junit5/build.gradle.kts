// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// kestrel-junit5 (ADR-0008, A and B): the optional JUnit 5 driving adapter, published as its own artifact so
// JUnit never reaches the core or a consumer that does not use it. It brings kestrel-core and JUnit's API and
// chooses no backend: the consumer declares the backend and the sidecar of their platform.
plugins {
    `maven-publish`
}

val kestrelDescription by extra("KESTREL JUnit 5 adapter: run a scenario from a test, with the outcome mapped to a JUnit result (only a passed scenario passes). Optional; bring a backend and its sidecar.")
val merged = listOf(":kestrel-adapters:junit5")
merged.forEach { evaluationDependsOn(it) }

dependencies {
    api(project(":kestrel-dist:kestrel-core"))
    // A consumer has JUnit; this is the API the extension is written against, and Gradle takes the highest version.
    api(libs.junit.jupiter.api)
    // Only to compile the Javadoc of the merged sources; never a dependency of the published artifact.
    compileOnly(project(":kestrel-adapters:junit5"))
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
