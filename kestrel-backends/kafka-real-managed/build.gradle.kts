// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// The managed provisioner of the real Kafka backend (#299, ADR-0021): a pinned Apache Kafka broker in a container,
// through Testcontainers. It is a separate artifact so that the backend itself, and the distribution built on it,
// never need Docker. No Testcontainers type appears in a public signature.
dependencies {
    api(project(":kestrel-backends:kafka-real"))
    implementation(libs.kafka.clients)
    implementation(libs.testcontainers)
}
