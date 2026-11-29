// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.junit5;

import org.opentest4j.AssertionFailedError;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioResult;

/**
 * The scenario verified nothing and the policy does not abort the test: {@code Unsupported} or {@code Inapplicable}
 * under their failing policy, or {@code Invalid}, which is never skippable. A test that threw this is failed, not
 * passed and not aborted.
 */
public final class ScenarioNotVerifiedError extends AssertionFailedError {

    private static final long serialVersionUID = 1L;

    private final transient ScenarioResult result;

    ScenarioNotVerifiedError(String message, ScenarioResult result) {
        super(message);
        this.result = result;
    }

    public ScenarioResult result() {
        return result;
    }
}
