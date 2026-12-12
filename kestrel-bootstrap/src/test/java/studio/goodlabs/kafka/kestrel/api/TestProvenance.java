// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.util.Map;
import java.util.Optional;

/** A fixed provenance for tests that build a handle directly. */
final class TestProvenance {
    private TestProvenance() {}
    static RunProvenance of() {
        return new RunProvenance("test", Optional.empty(), Map.of(), Optional.empty(), "test", Optional.empty(), Optional.empty(), Optional.empty());
    }
}
