// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;

/**
 * The seven-component constructor of before the scenario-run surface (D9) still exists, and it means what it
 * meant: a host without scenario runs, which is exactly the surface a caller of that constructor was built against.
 */
class HostOptionsCompatibilityTest {

    @Test
    void theSevenComponentConstructorStillBuildsAHostWithoutScenarioRuns() {
        try (BackendRegistry registry = BackendRegistry.of(java.util.List.of())) {
            HostOptions options = new HostOptions(
                    registry, "sha-256:" + "0".repeat(64), 0, HostLimits.defaults(), true, true, true);

            assertThat(options.scenarios()).as("the surface before scenario runs").isFalse();
            assertThat(options.runLimits()).isEqualTo(RunLimits.defaults());
            assertThat(options.witnesses()).isTrue();
            assertThat(options.faults()).isTrue();
            assertThat(options.holds()).isTrue();
        }
    }
}
