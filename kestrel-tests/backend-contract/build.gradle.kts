// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

plugins {
    `java-test-fixtures`
}

// The contract suite lives in src/main so that any backend module's tests can reuse it.
dependencies {
    api(project(":kestrel-application"))
    api(platform(libs.junit.bom))
    api(libs.junit.jupiter)
    api(libs.assertj.core)

    // The doubles of the fixtures can run on time a test controls (docs/development/test-determinism.md).
    testFixturesApi(project(":kestrel-tests:determinism"))
    testImplementation(project(":kestrel-backends:inmemory-stub"))
}
