// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// The real Apache Kafka backend (#299, ADR-0021): an interposer in front of a real Kafka cluster and the
// backend that drives it through the ports of the application. It parses frames with the Kafka client's own
// protocol classes. It never depends on Docker or Testcontainers: managed provisioning is a separate artifact.
dependencies {
    api(project(":kestrel-application"))
    implementation(libs.kafka.clients)
}

// Test fixtures that build Kafka record batches for the kafka-clients line under test (the root build's kafkaRecordsFixture).
@Suppress("UNCHECKED_CAST")
sourceSets.named("test") { java.srcDirs(rootProject.extra["kafkaRecordsFixture"] as List<File>) }
