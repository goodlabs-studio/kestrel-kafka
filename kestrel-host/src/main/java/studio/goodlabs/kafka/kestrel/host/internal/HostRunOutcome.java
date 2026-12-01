// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioResult;

/** The final host arbitration, performed under the same monitor as cancellation admission. */
final class HostRunOutcome {
    private HostRunOutcome() {}

    static ScenarioResult atCommit(ScenarioResult result, boolean cancelled) {
        if (!cancelled) return result;
        // Do not turn an infrastructure failure (including failed cleanup) or a refusal into cancellation.
        // A behavioural verdict not yet published is diagnostic once cancellation wins the commit boundary.
        ScenarioOutcome outcome = result.outcome();
        if (outcome instanceof ScenarioOutcome.Passed passed) {
            outcome = new ScenarioOutcome.Cancelled("cancelled before terminal publication", passed.assertions());
        } else if (outcome instanceof ScenarioOutcome.Failed failed) {
            outcome = new ScenarioOutcome.Cancelled("cancelled before terminal publication; prior failure: " + failed.detail(), failed.assertions());
        } else {
            return result;
        }
        return new ScenarioResult(outcome, result.selection(), result.steps(), result.evidence());
    }
}
