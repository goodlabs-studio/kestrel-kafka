// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

rootProject.name = "kestrel-kafka"

include(
    ":kestrel-domain",
    ":kestrel-application",
    ":kestrel-definition",
    ":kestrel-bootstrap",
    ":kestrel-host",
    ":kestrel-adapters:compatibility-registry",
    ":kestrel-adapters:grpc",
    ":kestrel-adapters:junit5",
    ":kestrel-adapters:kafka-actors",
    ":kestrel-docs",
    ":kestrel-dist:kestrel-core",
    ":kestrel-dist:kestrel-backend-kfake",
    ":kestrel-dist:kestrel-backend-kafka",
    ":kestrel-dist:kestrel-backend-kafka-managed",
    ":kestrel-dist:kestrel-junit5",
    ":kestrel-dist:kestrel-kafka-actors",
    ":kestrel-dist:kestrel-backend-kfake-sidecar",
    ":kestrel-backends:inmemory-stub",
    ":kestrel-backends:kfake",
    ":kestrel-backends:kafka-real",
    ":kestrel-backends:kafka-real-managed",
    ":kestrel-tests:architecture",
    ":kestrel-tests:backend-contract",
    ":kestrel-tests:determinism",
    ":kestrel-tests:kfake-backend",
    ":kestrel-tests:remote-go",
    ":kestrel-tests:simulator-conformance",
    ":kestrel-tests:end-to-end",
)

// Exploratory spikes are excluded from the default build and from CI. They need Go on the
// PATH and are run explicitly:  ./gradlew -Pkestrel.spikes :kestrel-spikes:kfake-java-client:test
if (providers.gradleProperty("kestrel.spikes").isPresent) {
    include(":kestrel-spikes:kfake-java-client")
}
