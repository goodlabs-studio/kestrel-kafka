// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// Deterministic time and execution for tests of KESTREL itself (docs/development/test-determinism.md).
// Test-only: nothing published depends on it.
dependencies {
    api(project(":kestrel-application"))
}
