// -- KESTREL License --------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- End KESTREL License ----------------------------------

dependencies {
    api(project(":kestrel-domain"))

    // Deterministic time and execution for the temporal tests (docs/development/test-determinism.md).
    testImplementation(project(":kestrel-tests:determinism"))
}
