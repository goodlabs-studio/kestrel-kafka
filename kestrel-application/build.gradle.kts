// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

dependencies {
    api(project(":kestrel-domain"))

    // Deterministic time and execution for the temporal tests (docs/development/test-determinism.md).
    testImplementation(project(":kestrel-tests:determinism"))
}
