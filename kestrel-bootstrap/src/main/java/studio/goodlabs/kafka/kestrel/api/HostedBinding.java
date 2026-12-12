// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.util.List;
import java.util.Objects;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorBinding;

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

    /**
     * The typed actor plan runs through the caller's own {@link OperationBinding}: KESTREL invokes its operations in the plan's
     * sequence with inputs only and judges what it reports.
     *
     * @param binding the implementation under test
     * @param interventions the consumer's explicit choice for each intervention checkpoint the plan declares, in the plan's order;
     *        empty when the plan declares none
     */
    record Operations(OperationBinding binding, List<ActorBinding.Intervention> interventions) implements HostedBinding<WorkloadObservations> {
        public Operations {
            Objects.requireNonNull(binding, "binding");
            interventions = List.copyOf(interventions);
        }
    }

    /** A retained legacy phase recipe runs through the caller's {@link PhaseExecutor}, a Java-only bridge. */
    record Phases(PhaseExecutor executor) implements HostedBinding<WorkloadObservations> {
        public Phases { Objects.requireNonNull(executor, "executor"); }
    }

    /** A Java-only native definition runs the caller's {@link Workload}. */
    record NativeWorkload<R extends WorkloadObservations>(Workload<R> workload) implements HostedBinding<R> {
        public NativeWorkload { Objects.requireNonNull(workload, "workload"); }
    }
}
