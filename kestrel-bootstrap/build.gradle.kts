// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// Composition root: the only module that discovers and wires implementations.
dependencies {
    api(project(":kestrel-application"))
    implementation(project(":kestrel-adapters:compatibility-registry"))

    // Deterministic time for the tests of the shutdown bound (docs/development/test-determinism.md).
    testImplementation(project(":kestrel-tests:determinism"))

    // The in-memory stub is a test double, so it is wired only for tests.
    testRuntimeOnly(project(":kestrel-backends:inmemory-stub"))
}
