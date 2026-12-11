// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.util.Objects;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;

/**
 * Who performs the declared client operations of a hosted run, one whose whole lifecycle KESTREL drives. The consumer drives
 * the control lane itself only through {@link ExecutionRequest.External}.
 *
 * @param <R> the report type of the workload, {@link WorkloadObservations} for every binding but {@link NativeWorkload}
 */
public sealed interface HostedBinding<R extends WorkloadObservations> {
    /** The definition declares no workload. */
    HostedBinding<WorkloadObservations> NONE = new None();

    /** No workload: the definition's steps and assertions are everything. Use {@link #NONE}. */
    record None() implements HostedBinding<WorkloadObservations> {}

    /** The typed actor plan runs through an executor installed in the facade and selected by its exact reference. */
    record Managed(ActorExecutorProvider.Reference executor) implements HostedBinding<WorkloadObservations> {
        public Managed { Objects.requireNonNull(executor, "executor"); }
    }

    /** The typed actor plan runs through an executor the caller supplies. */
    record Operations(ActorExecutor executor) implements HostedBinding<WorkloadObservations> {
        public Operations { Objects.requireNonNull(executor, "executor"); }
    }

    /** A Java-only native definition runs the caller's {@link Workload}. */
    record NativeWorkload<R extends WorkloadObservations>(Workload<R> workload) implements HostedBinding<R> {
        public NativeWorkload { Objects.requireNonNull(workload, "workload"); }
    }
}
