// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.util.List;
import java.util.Objects;
import studio.goodlabs.kafka.kestrel.domain.outcome.StepResult;

/**
 * One thing that happened to a run, in the order the run recorded it. Sequences are 1, 2, 3, ... without gaps, and a
 * {@link Terminal} event is always the last. The events mirror the remote {@code RunEvent} one to one (a remote
 * {@code workload_checkpoint_changed} is {@link CheckpointArrived} or {@link CheckpointResumed} here). Events describe
 * the run; they are claims of the caller or the engine's own transitions, never backend evidence.
 */
public sealed interface RunEvent {
    /** 1 for the first event of the run, then one more each time. */
    long sequence();

    /** The run entered {@code state}; the first event of every run is its creation. */
    record StateChanged(long sequence, RunHandle.State state) implements RunEvent {
        public StateChanged { Objects.requireNonNull(state, "state"); }
    }

    /** The run published the bootstrap servers an external workload connects to. */
    record EndpointsPublished(long sequence, List<String> bootstrapServers) implements RunEvent {
        public EndpointsPublished { bootstrapServers = List.copyOf(bootstrapServers); }
    }

    /** A step changed status. */
    record StepChanged(long sequence, StepResult step) implements RunEvent {
        public StepChanged { Objects.requireNonNull(step, "step"); }
    }

    /** The workload claimed to have reached a checkpoint. */
    record CheckpointArrived(long sequence, String checkpoint) implements RunEvent {
        public CheckpointArrived { Objects.requireNonNull(checkpoint, "checkpoint"); }
    }

    /** The engine permitted the workload to continue past a checkpoint. */
    record CheckpointResumed(long sequence, String checkpoint) implements RunEvent {
        public CheckpointResumed { Objects.requireNonNull(checkpoint, "checkpoint"); }
    }

    /** The workload signalled a declared barrier. */
    record BarrierSignalled(long sequence, String name) implements RunEvent {
        public BarrierSignalled { Objects.requireNonNull(name, "name"); }
    }

    /** The product intervention the workload performed at a checkpoint was recorded (a claim, not proof of its effect). */
    record InterventionRecorded(long sequence, String checkpoint) implements RunEvent {
        public InterventionRecorded { Objects.requireNonNull(checkpoint, "checkpoint"); }
    }

    /** The run admitted the workload's completion claim. */
    record CompletionAccepted(long sequence) implements RunEvent {}

    /** The last event of a run: its immutable result. */
    record Terminal(long sequence, RunHandle.Result<?> result) implements RunEvent {
        public Terminal { Objects.requireNonNull(result, "result"); }
    }
}
