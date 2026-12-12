// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;

/** What a run's outcome is when its binding session ends it before the engine runs (the consumer never attached, or was cancelled first). */
final class BindingOutcomes {
    private BindingOutcomes() {}

    static ScenarioOutcome of(BindingMachine.Ending ending) {
        return switch (ending.kind()) {
            case INFRASTRUCTURE -> new ScenarioOutcome.InfrastructureError(ending.detail());
            case INVALID -> new ScenarioOutcome.Invalid(ending.detail());
            case CANCELLED, DEADLINE -> new ScenarioOutcome.Cancelled(ending.detail());
        };
    }
}
