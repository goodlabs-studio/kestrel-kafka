// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.junit5;

import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioResult;

/** The run was cancelled (outcome {@code Cancelled}). A cancelled run verified nothing: it is neither a pass nor an abort. */
public final class ScenarioCancelledException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    private final transient ScenarioResult result;

    ScenarioCancelledException(String message, ScenarioResult result) {
        super(message);
        this.result = result;
    }

    public ScenarioResult result() {
        return result;
    }
}
