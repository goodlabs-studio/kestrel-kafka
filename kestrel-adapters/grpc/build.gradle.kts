// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// The only module with protobuf and gRPC on its classpath. The schema lives in kestrel-protocol and
// is compiled here by Gradle (protoc and the gRPC plugin are fetched as pinned Maven artifacts, so
// nothing is installed locally and no generated source is checked in). Consumers of the published
// artifact need no protoc.
plugins {
    alias(libs.plugins.protobuf)
}

sourceSets {
    main {
        proto {
            srcDir("../../kestrel-protocol/src/main/proto")
            // The consumer API (ADR-0017) is compiled by kestrel-host; it is not the backend wire.
            exclude("kestrel/remote/**")
        }
    }
}

// The platform classifier of the native protoc binaries, chosen from the build machine so the same
// build runs on a Windows or macOS workstation and on Linux CI.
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
    api(libs.grpc.api)
    implementation(libs.grpc.stub)
    implementation(libs.grpc.protobuf)
    implementation(libs.protobuf.java)
    // The generated stubs carry @javax.annotation.Generated, which the JDK no longer ships.
    compileOnly(libs.annotations.api)

    testImplementation(project(":kestrel-tests:backend-contract"))
    testImplementation(testFixtures(project(":kestrel-tests:backend-contract")))
    testImplementation(project(":kestrel-backends:inmemory-stub"))
    testImplementation(libs.grpc.inprocess)
    // The launcher opens a real channel to a process it starts; a consumer gets this from kestrel-backend-kfake.
    testRuntimeOnly(libs.grpc.netty.shaded)
    testImplementation(libs.grpc.testing)
}
