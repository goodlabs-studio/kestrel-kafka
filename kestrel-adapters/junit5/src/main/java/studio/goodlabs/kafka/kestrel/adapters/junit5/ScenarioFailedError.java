// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.junit5;

import org.opentest4j.AssertionFailedError;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioResult;

/** The scenario ran and did not meet its contract (outcome {@code Failed}): a failed assertion or a passed deadline. */
public final class ScenarioFailedError extends AssertionFailedError {

    private static final long serialVersionUID = 1L;

    private final transient ScenarioResult result;

    ScenarioFailedError(String message, ScenarioResult result) {
        super(message);
        this.result = result;
    }

    public ScenarioResult result() {
        return result;
    }
}
