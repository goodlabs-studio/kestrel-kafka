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
