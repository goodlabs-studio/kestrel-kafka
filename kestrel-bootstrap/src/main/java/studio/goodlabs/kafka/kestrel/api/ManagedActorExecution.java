// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.util.ArrayList;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;
import studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver;
import studio.goodlabs.kafka.kestrel.application.service.ExternalWorkloadControl;
import studio.goodlabs.kafka.kestrel.application.service.ScenarioValidation;
import studio.goodlabs.kafka.kestrel.application.service.StepScenarioRunner;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorReportContract;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;

/**
 * Composition-root wiring shared by {@link Kestrel} and the host, not a consumer scenario engine: the one admission and
 * the one actor driver of a managed run. The canonical runner still owns order, checkpoints, independent witnesses and the
 * verdict; the executor only performs client I/O.
 */
public final class ManagedActorExecution {
    private ManagedActorExecution() {}

    /**
     * Pure admission of the complete plan. No client, backend or process is opened. Invalid definitions and targets are
     * {@link ScenarioOutcome.Invalid}; a well-formed plan that the executor or the Java receipt vocabulary cannot execute,
     * or one that needs an external intervention or barrier, is {@link ScenarioOutcome.Unsupported} at PREFLIGHT.
     * Empty means no known refusal: not a verdict and not backend qualification.
     */
    public static Optional<ScenarioOutcome> validate(PortableScenario definition, ExecutionTarget target, ActorExecutor executor) {
        return refusal(definition, target, executor).map(Finding::outcome);
    }

    /** The first refusal of the plan, with the part of the request it belongs to; {@code passed} are the parts already established. */
    record Finding(Preflight.Part part, String code, ScenarioOutcome outcome, Set<Preflight.Part> passed) {}

    private static Optional<Finding> found(Preflight.Part part, String code, ScenarioOutcome outcome, Preflight.Part... passed) {
        return Optional.of(new Finding(part, code, outcome, Set.of(passed)));
    }

    /** The one admission of a managed run, in the order every caller sees: definition, typed plan, executor, target. */
    static Optional<Finding> refusal(PortableScenario definition, ExecutionTarget target, ActorExecutor executor) {
        Objects.requireNonNull(definition); Objects.requireNonNull(target); Objects.requireNonNull(executor);
        var invalid = ScenarioValidation.validate(definition);
        if (invalid.isPresent()) return found(Preflight.Part.DEFINITION, "definition.invalid", invalid.orElseThrow());
        if (definition.actorPlan().isEmpty())
            return found(Preflight.Part.BINDING, "binding.typed-plan-required",
                    new ScenarioOutcome.Invalid("managed execution requires a typed actor plan"), Preflight.Part.DEFINITION);
        var plan = definition.actorPlan().orElseThrow();
        var before = new Preflight.Part[] {Preflight.Part.DEFINITION, Preflight.Part.BINDING};
        if (!definition.externalBarriers().isEmpty() || !plan.interventionCheckpoints().isEmpty())
            return found(Preflight.Part.EXECUTOR, "executor.external-interventions-unsupported",
                    new ScenarioOutcome.Unsupported(Set.of(), UnsupportedStage.PREFLIGHT,
                            "managed actor execution requires a plan without external interventions or barriers (#361)"), before);
        if (!ActorReportContract.supportsJava(plan))
            return found(Preflight.Part.EXECUTOR, "executor.receipt-vocabulary",
                    new ScenarioOutcome.Unsupported(Set.of(), UnsupportedStage.PREFLIGHT,
                            "Java typed receipt vocabulary does not cover this actor plan"), before);
        var refusal = executor.unsupported(definition, target);
        if (refusal.isPresent())
            return found(Preflight.Part.EXECUTOR, "executor.unsupported",
                    new ScenarioOutcome.Unsupported(Set.of(), UnsupportedStage.PREFLIGHT, refusal.orElseThrow()), before);
        var executed = new Preflight.Part[] {Preflight.Part.DEFINITION, Preflight.Part.BINDING, Preflight.Part.EXECUTOR};
        final Scenario bound;
        try { bound = definition.bindTarget(target.bind(definition.scenario().cluster())); }
        catch (IllegalArgumentException malformed) {
            return found(Preflight.Part.TARGET, "target.invalid", new ScenarioOutcome.Invalid(malformed.getMessage()), executed);
        }
        var targetInvalid = ScenarioValidation.validateTarget(bound);
        if (targetInvalid.isPresent()) return found(Preflight.Part.TARGET, "target.invalid", targetInvalid.orElseThrow(), executed);
        var whole = ScenarioValidation.validate(bound, StepScenarioRunner.withWorkload(driver(plan, executor, completion -> {})));
        return whole.isPresent()
                ? found(Preflight.Part.DEFINITION, "definition.invalid", whole.orElseThrow(), Preflight.Part.BINDING, Preflight.Part.EXECUTOR, Preflight.Part.TARGET)
                : Optional.empty();
    }

    /**
     * Canonical plan order, checkpoint coordination and receipt admission on the run-owned workload thread. One session owns
     * every native or exact-wire resource; actions run under the ids the plan gave them. The actual completion is
     * validated against the plan before it is exposed, and delivered to {@code completed} only after the session has closed
     * successfully and the thread was never interrupted. A failed, partial or cancelled run never delivers a completion.
     */
    public static WorkloadDriver.Cooperative driver(ActorWorkload plan, ActorExecutor executor,
            Consumer<ActorReportContract.Completion> completed) {
        Objects.requireNonNull(plan); Objects.requireNonNull(executor); Objects.requireNonNull(completed);
        return new WorkloadDriver.Cooperative() {
            @Override public ClientProfile clientProfile() { return executor.clientProfile(); }
            @Override public WorkloadObservations run(studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints endpoints,
                    Checkpoints checkpoints) throws Exception {
                if (!plan.checkpoints().equals(checkpoints.names())) throw new IllegalStateException("selected checkpoints differ from actor plan");
                final ActorReportContract.Completion completion;
                var done = new ArrayList<ActionId>();
                try (var session = executor.open(plan, endpoints)) {
                    for (var planned : plan.actions()) {
                        if (Thread.currentThread().isInterrupted()) throw new InterruptedException("actor execution interrupted");
                        var action = planned.action();
                        if (action instanceof ActorWorkload.Checkpoint checkpoint) checkpoints.checkpoint(checkpoint.name());
                        else session.execute(planned.id(), action);
                        done.add(planned.id());
                    }
                    if (Thread.currentThread().isInterrupted()) throw new InterruptedException("actor execution interrupted before completion");
                    completion = new ActorReportContract.Completion(done, plan.actors().stream().map(ActorWorkload.Actor::id).toList(), session.reports());
                    ActorReportContract.validateJava(plan, completion);
                }
                if (Thread.currentThread().isInterrupted()) throw new InterruptedException("actor execution interrupted during cleanup");
                // The projection and the full typed completion are one admitted claim.
                completed.accept(completion);
                return completion.observations().orElseGet(ExternalWorkloadControl.Done::new);
            }
        };
    }
}
