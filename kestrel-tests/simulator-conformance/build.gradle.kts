// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// The comparison contract of ADR-0009 as code (the result record and the verdict function), the validated
// fidelity catalogue, and the real-Kafka reference fixture. Everything here is Docker-free except
// RealKafkaFixture, which only runs when a test asks for it: ordinary builds never start a container.
// Like backend-contract it is a library in src/main so that the module that owns a backend's sidecar can run it.
dependencies {
    api(platform(libs.junit.bom))
    api(libs.junit.jupiter)
    api(libs.assertj.core)
    api(libs.kafka.clients)
    api(libs.testcontainers)
}

// The catalogue tests read the catalogue, its retained results and the list of what kfake advertises from the repository. They are
// inputs of the test task: without them a change to a row or to a result alone is "up to date" and passes without running anything.
tasks.test {
    inputs.dir(rootProject.layout.projectDirectory.dir("docs/conformance")).withPropertyName("conformanceEvidence")
    inputs.file(rootProject.layout.projectDirectory.file("kestrel-backends/kfake/adapter/capability/capability.go")).withPropertyName("kfakeCapabilities")
}
