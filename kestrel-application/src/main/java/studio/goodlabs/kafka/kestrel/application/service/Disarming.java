// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.FaultInjectionPort;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;

/**
 * Disarming for a caller whose goal is that the rule is not armed. A backend says {@code not-found} for a rule
 * it does not hold (#160), which for such a caller is the goal already reached, not a failure: an arm that
 * threw before it installed anything, a rule the backend dropped, a rule disarmed twice. Every other failure
 * (a timeout, a lost connection, an unresolved call) is still a failure, because it does not say that the
 * rule is gone.
 */
final class Disarming {

    private Disarming() {}

    static void toAbsence(FaultInjectionPort faults, RuleId id) {
        try {
            faults.disarm(id);
        } catch (BackendError.NotFound absent) {
            // The backend holds no such rule: this is what the caller wanted.
        }
    }
}
