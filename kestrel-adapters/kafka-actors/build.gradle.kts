// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// Optional driving adapter: no Kafka client dependency enters kestrel-core.
dependencies {
    api(project(":kestrel-bootstrap"))
    implementation(libs.kafka.clients)
}

// Test fixtures that reach kafka-clients the same way on every line under test (the root build's kafkaRecordsFixture).
@Suppress("UNCHECKED_CAST")
sourceSets.named("test") { java.srcDirs(rootProject.extra["kafkaRecordsFixture"] as List<File>) }
