// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.junit5;

import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioResult;

/**
 * The backend, its process, its transport or its observation failed (outcome {@code InfrastructureError}). Not an
 * assertion failure, so a report can tell a broken environment from a recovery that did not hold.
 */
public final class ScenarioInfrastructureException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    private final transient ScenarioResult result;

    ScenarioInfrastructureException(String message, ScenarioResult result) {
        super(message);
        this.result = result;
    }

    public ScenarioResult result() {
        return result;
    }
}
