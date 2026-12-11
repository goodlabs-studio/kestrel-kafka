// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// kestrel-definition (#525, O3): the one canonical codec of a portable scenario definition. It owns the generated protobuf
// MESSAGES of the consumer API (kestrel/remote/v1), the encoder from the domain's definition to that wire form, the decoders of
// the parts the canonical digest needs, and the canonical `definition/v1` digest. The Java engine (through kestrel-bootstrap) and
// the remote host both use it, so a definition has one digest wherever it is computed.
//
// Dependencies point inward: this module depends on the domain and on the protobuf runtime, nothing else. The domain and the
// application stay protobuf-free (ArchUnit rules enforce it); the gRPC service stubs and everything about transport stay in
// kestrel-host. It is not published on its own: kestrel-dist/kestrel-core merges it, as it merges the domain and the application.
plugins {
    alias(libs.plugins.protobuf)
}

sourceSets {
    main {
        proto {
            srcDir("../kestrel-protocol/src/main/proto")
            // Only the consumer API: the backend wire (kestrel/control) is compiled by the gRPC adapter and stays out of kestrel-core's jar.
            exclude("kestrel/control/**")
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
}

dependencies {
    api(project(":kestrel-domain"))
    api(libs.protobuf.java)
}
