// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.outcome;

/** Where one step of a run stands (D8-16). A step ends in exactly one of the terminal statuses, once. */
public enum StepStatus {
    /** Declared and not started yet. */
    PENDING,
    /** Started and not ended. */
    RUNNING,
    /** Ended normally. */
    COMPLETED,
    /** Ended the run: it is the step that failed, or whose evidence could not be trusted. */
    FAILED,
    /** Interrupted before it ended, by the caller or because a sibling branch failed. */
    CANCELLED,
    /** On a path that was not taken (the other arm of a conditional). */
    SKIPPED,
    /** The run ended before it was started. */
    NOT_REACHED;

    /** Whether the status is final: a step that has reached it does not change again. */
    public boolean terminal() {
        return this != PENDING && this != RUNNING;
    }
}
