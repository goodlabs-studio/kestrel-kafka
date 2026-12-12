// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.junit5;

/**
 * The test stopped waiting before the run ended. It is a caller's wait timeout, not a KESTREL outcome and not a run deadline (a run
 * that reaches its deadline ends as {@code Failed}): the run was cancelled and closed, and there is no result to map, so the test
 * fails with this and never passes.
 */
public final class ScenarioWaitTimeoutException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    ScenarioWaitTimeoutException(String message) {
        super(message);
    }
}
