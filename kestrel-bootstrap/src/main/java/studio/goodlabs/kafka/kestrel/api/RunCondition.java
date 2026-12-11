// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.util.Objects;

/**
 * Something a run can come to, to be awaited with {@link Run#awaitCondition}. Every condition is a fact recorded in the run's
 * event sequence, so a condition that already holds when the wait begins is satisfied at once, and one that never will
 * ends with the run ({@link AwaitResult.Kind#TERMINAL_FIRST}) instead of waiting out the bound.
 */
public sealed interface RunCondition {
    /** The run published the bootstrap servers the workload connects to (an external workload only). */
    record EndpointsPublished() implements RunCondition {}

    /** The workload claimed to have reached the checkpoint. */
    record CheckpointArrived(String checkpoint) implements RunCondition {
        public CheckpointArrived { Objects.requireNonNull(checkpoint, "checkpoint"); }
    }

    /** The engine permitted the workload to continue past the checkpoint. */
    record CheckpointResumed(String checkpoint) implements RunCondition {
        public CheckpointResumed { Objects.requireNonNull(checkpoint, "checkpoint"); }
    }

    /** The step at {@code path} (its dotted position, as in {@code StepResult.path()}) ended in a terminal status. */
    record StepFinished(String path) implements RunCondition {
        public StepFinished { Objects.requireNonNull(path, "path"); }
    }

    /** The run ended; its result is on the {@link AwaitResult}. */
    record Terminal() implements RunCondition {}
}
