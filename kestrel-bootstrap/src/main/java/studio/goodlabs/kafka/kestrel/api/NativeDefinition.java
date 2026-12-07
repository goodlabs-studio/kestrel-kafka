// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.util.Objects;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;

/** A native experiment and the report type its binding must produce. */
public record NativeDefinition<R extends WorkloadObservations>(Scenario scenario, Class<R> reportType) {
    public NativeDefinition {
        Objects.requireNonNull(scenario);
        Objects.requireNonNull(reportType);
        for (var assertion : scenario.assertions()) {
            if (assertion instanceof NativeAssertion<?> typed && !typed.reportType().isAssignableFrom(reportType)) {
                throw new IllegalArgumentException("native assertion report type does not match definition: " + typed.name());
            }
        }
    }
}
