// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.outcome;

public enum FailureReason {
    /** The scenario ran and an assertion did not hold. */
    ASSERTION_FAILED,
    /** The scenario's own deadline elapsed. Not a backend timeout, which is an infrastructure error. */
    DEADLINE_EXCEEDED,
    /** A bounded repetition used every iteration without its condition holding (D8-07). */
    RETRIES_EXHAUSTED
}
