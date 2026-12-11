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
 * An {@link ExecutionRequest} still missing its binding. The drafts are immutable: every step returns a new draft. The target
 * must be chosen before the binding, so a request never silently runs somewhere else than where its author said; a missing
 * target is {@link IllegalStateException}.
 */
public final class Draft {
    private Draft() {}

    /** A portable definition, fresh from {@link ExecutionRequest#of(studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario)}. */
    public static final class Portable {
        private final DefinitionSource.Portable definition;
        private final ExecutionTarget target;
        private final RunPolicy policy;

        Portable(DefinitionSource.Portable definition, ExecutionTarget target, RunPolicy policy) {
            this.definition = definition; this.target = target; this.policy = Objects.requireNonNull(policy, "policy");
        }
        /** Where the run executes. The target is never part of the definition or its digest. */
        public Portable on(ExecutionTarget value) { return new Portable(definition, Objects.requireNonNull(value, "target"), policy); }
        /** How long evidence is kept and how long cleanup may take. */
        public Portable policy(RunPolicy value) { return new Portable(definition, target, Objects.requireNonNull(value, "policy")); }
        /** The definition declares no workload. A definition that does is {@code Invalid} here. */
        public ExecutionRequest.Hosted<WorkloadObservations> unbound() { return hosted(HostedBinding.NONE); }
        /** The typed actor plan runs through the executor installed in the facade under this exact reference. */
        public ExecutionRequest.Hosted<WorkloadObservations> managed(ActorExecutorProvider.Reference executor) {
            return hosted(new HostedBinding.Managed(executor));
        }
        /**
         * The typed actor plan runs through the caller's own implementation: KESTREL invokes the operations it declares, in the plan's
         * sequence, with inputs only, and judges what it reports. For a plan that declares intervention checkpoints use
         * {@link #operations(OperationBinding, ActorBinding.Intervention...)}.
         */
        public ExecutionRequest.Hosted<WorkloadObservations> operations(OperationBinding binding) {
            return hosted(new HostedBinding.Operations(binding, List.of()));
        }
        /**
         * As {@link #operations(OperationBinding)}, with the consumer's explicit choice for each intervention checkpoint the plan declares
         * (an {@code EXTERNAL} choice names a product action the binding declares), in the plan's order.
         */
        public ExecutionRequest.Hosted<WorkloadObservations> operations(OperationBinding binding, ActorBinding.Intervention... interventions) {
            return hosted(new HostedBinding.Operations(binding, List.of(interventions)));
        }
        /**
         * A retained legacy phase recipe (a catalogue entry whose workload is a list of phases) runs through the caller's
         * {@link PhaseExecutor}. A Java-only bridge; see {@link PhaseExecutor}.
         */
        public ExecutionRequest.Hosted<WorkloadObservations> phases(PhaseExecutor executor) {
            return hosted(new HostedBinding.Phases(executor));
        }
        /** The caller drives the control lane: start it with {@link Kestrel.ScenarioAccess#startExternal}. */
        public ExecutionRequest.External external(ExternalWorkloadBinding binding) {
            return new ExecutionRequest.External(definition, target(), binding, policy);
        }
        private ExecutionRequest.Hosted<WorkloadObservations> hosted(HostedBinding<WorkloadObservations> binding) {
            return new ExecutionRequest.Hosted<>(definition, target(), binding, policy);
        }
        private ExecutionTarget target() {
            if (target == null) throw new IllegalStateException("an execution target is required: call on(target) first");
            return target;
        }
    }

    /** A native definition, fresh from {@link ExecutionRequest#of(NativeDefinition)}. */
    public static final class Native<R extends WorkloadObservations> {
        private final DefinitionSource.Native<R> definition;
        private final ExecutionTarget target;
        private final RunPolicy policy;

        Native(DefinitionSource.Native<R> definition, ExecutionTarget target, RunPolicy policy) {
            this.definition = definition; this.target = target; this.policy = Objects.requireNonNull(policy, "policy");
        }
        /** Where the run executes. */
        public Native<R> on(ExecutionTarget value) { return new Native<>(definition, Objects.requireNonNull(value, "target"), policy); }
        /** How long evidence is kept and how long cleanup may take. */
        public Native<R> policy(RunPolicy value) { return new Native<>(definition, target, Objects.requireNonNull(value, "policy")); }
        /** The workload the runner invokes once, on a thread it owns, when the scenario's {@code StartWorkload} step is reached. */
        public ExecutionRequest.Hosted<R> workload(Workload<R> workload) {
            if (target == null) throw new IllegalStateException("an execution target is required: call on(target) first");
            return new ExecutionRequest.Hosted<>(definition, target, new HostedBinding.NativeWorkload<>(workload), policy);
        }
    }
}
