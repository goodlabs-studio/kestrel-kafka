// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// Optional driving adapter: no Kafka client dependency enters kestrel-core.
dependencies {
    api(project(":kestrel-bootstrap"))
    implementation(libs.kafka.clients)
}
