// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// kestrel-core (ADR-0008, B): the domain, the application, the composition root, the compatibility
// registry and the canonical definition codec, assembled into ONE published jar. The internal Gradle
// modules keep their boundaries (and ArchUnit keeps checking them where they are); they are not published
// separately. There is no gRPC here: the transport belongs to the backend artifact. The definition codec
// (#525, O3) is the one place of this jar that uses protobuf, so protobuf-java is its one runtime dependency;
// the domain and the application stay protobuf-free.
plugins {
    `maven-publish`
}

val kestrelDescription by extra("KESTREL core: scenario model, outcomes, ports, the scenario runner and the Kafka compatibility model. Backend-independent and free of transport dependencies.")
val merged = listOf(
    ":kestrel-domain",
    ":kestrel-application",
    ":kestrel-bootstrap",
    ":kestrel-definition",
    ":kestrel-adapters:compatibility-registry",
)
merged.forEach { evaluationDependsOn(it) }

dependencies {
    // What the merged definition codec needs at runtime; the consumer resolves it from the POM, as for every other artifact.
    api(libs.protobuf.java)
}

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
    // Hand-written sources; the generated wire classes are derived from the schema, which is included instead.
    from(merged.map { mainOf(it).allSource }) { exclude("**/wire/**", "kestrel/**/*.proto") }
    from(rootProject.layout.projectDirectory.dir("kestrel-protocol/src/main/proto/kestrel/remote")) { into("proto/kestrel/remote") }
    duplicatesStrategy = DuplicatesStrategy.FAIL
}

tasks.javadoc {
    source(merged.map { mainOf(it).allJava })
    // The generated wire types are internal and are not documented.
    exclude("**/wire/**")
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
