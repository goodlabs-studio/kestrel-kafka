// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// kestrel-backend-kfake (ADR-0008, B): the gRPC adapter, with the generated control-protocol classes,
// and the checksums of the sidecar executables it will verify before launching one. Everything
// transport-specific is here, so replacing the backend replaces this artifact and kestrel-core stays
// transport-free. The launcher itself is not implemented yet.
plugins {
    `maven-publish`
}

val kestrelDescription by extra("KESTREL kfake backend: the gRPC adapter to the kfake sidecar and the checksums of the packaged executables.")
evaluationDependsOn(":kestrel-adapters:grpc")
val grpcMain = project(":kestrel-adapters:grpc").extensions.getByType<SourceSetContainer>()["main"]
val sidecar = project(":kestrel-dist:kestrel-backend-kfake-sidecar")

dependencies {
    api(project(":kestrel-dist:kestrel-core"))
    api(libs.grpc.api)
    implementation(libs.grpc.stub)
    implementation(libs.grpc.protobuf)
    implementation(libs.protobuf.java)
    // The channel transport the launcher needs to reach the sidecar it starts, so a consumer adds nothing.
    runtimeOnly(libs.grpc.netty.shaded)
    // Only to compile the Javadoc of the merged sources; never a dependency of the published artifact.
    compileOnly(project(":kestrel-adapters:grpc"))
    compileOnly(libs.annotations.api)
}

tasks.jar {
    dependsOn(":kestrel-adapters:grpc:jar", "${sidecar.path}:sidecarChecksums")
    from({ zipTree(project(":kestrel-adapters:grpc").tasks.named<Jar>("jar").get().archiveFile) }) {
        exclude("META-INF/MANIFEST.MF")
    }
    // What the launcher verifies a sidecar executable against before it runs it (ADR-0008, C).
    from(sidecar.layout.buildDirectory.file("sidecar/sidecar-checksums.properties")) {
        into("META-INF/kestrel")
    }
}

val sourcesJar by tasks.registering(Jar::class) {
    archiveClassifier.set("sources")
    // Hand-written sources and the schema; the generated classes are derived from the schema.
    from(project(":kestrel-adapters:grpc").layout.projectDirectory.dir("src/main/java"))
    from(rootProject.layout.projectDirectory.dir("kestrel-protocol/src/main/proto")) { into("proto") }
}

tasks.javadoc {
    source(project(":kestrel-adapters:grpc").layout.projectDirectory.dir("src/main/java"))
    classpath = files(grpcMain.compileClasspath, grpcMain.output)
    // The generated wire types are internal and are not documented.
    exclude("**/wire/**")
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
