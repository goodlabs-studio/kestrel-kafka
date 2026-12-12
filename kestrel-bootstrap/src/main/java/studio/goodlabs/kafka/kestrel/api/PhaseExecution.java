// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver;
import studio.goodlabs.kafka.kestrel.application.service.ExternalWorkloadControl;
import studio.goodlabs.kafka.kestrel.application.service.ScenarioValidation;
import studio.goodlabs.kafka.kestrel.application.service.StepScenarioRunner;
import studio.goodlabs.kafka.kestrel.domain.assertion.ReadbackReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;

/**
 * The walk of a retained legacy phase recipe on behalf of a {@link PhaseExecutor}: the one admission and the one driver of the bridge
 * (consolidation design 8.4). The engine owns the order of the phases, their checkpoints and the report keyed by phase; the executor
 * only performs an operation and reads back.
 */
final class PhaseExecution {
    private PhaseExecution() {}

    /** The operations the bridge can hand a performer as inputs only: the others embed an expectation (a committed offset, a metadata answer). */
    private static final Set<Catalogue.Operation> BRIDGED = EnumSet.of(Catalogue.Operation.READY, Catalogue.Operation.PRODUCE);

    private static Optional<ManagedActorExecution.Finding> refuse(Preflight.Part part, String code, ScenarioOutcome outcome, Preflight.Part... passed) {
        return Optional.of(new ManagedActorExecution.Finding(part, code, outcome, Set.of(passed)));
    }

    /** The first refusal of the request, empty when none is known; pure. */
    static Optional<ManagedActorExecution.Finding> refusal(DefinitionSource.Portable source, ExecutionTarget target, PhaseExecutor executor) {
        var definition = source.definition();
        var invalid = ScenarioValidation.validate(definition);
        if (invalid.isPresent()) return refuse(Preflight.Part.DEFINITION, "definition.invalid", invalid.orElseThrow());
        var before = new Preflight.Part[] {Preflight.Part.DEFINITION, Preflight.Part.BINDING};
        if (definition.actorPlan().isPresent())
            return refuse(Preflight.Part.BINDING, "binding.phases-for-typed-plan", new ScenarioOutcome.Invalid(
                    "the definition declares a typed actor plan: bind it with operations(binding), a phase executor is for a legacy phase recipe"), Preflight.Part.DEFINITION);
        if (source.origin().isEmpty() || source.origin().get().phases().isEmpty())
            return refuse(Preflight.Part.BINDING, "binding.phases-required", new ScenarioOutcome.Invalid(
                    "a phase executor runs the phases of a catalogue entry; this definition declares none"), Preflight.Part.DEFINITION);
        var entry = source.origin().get();
        var phases = entry.phases();
        var unsupported = new ArrayList<String>();
        for (int i = 0; i < phases.size(); i++) {
            var operation = phases.get(i).operation();
            if (!BRIDGED.contains(operation) || (operation != Catalogue.Operation.READY && !executor.operations().contains(operation)))
                unsupported.add("phase " + i + " (" + operation + ")");
        }
        if (!unsupported.isEmpty())
            return refuse(Preflight.Part.EXECUTOR, "executor.phase-operation-unsupported", new ScenarioOutcome.Unsupported(Set.of(), UnsupportedStage.PREFLIGHT,
                    "the executor does not perform " + unsupported + "; the bridge hands a performer " + BRIDGED + " only and the executor declares " + executor.operations()), before);
        var executed = new Preflight.Part[] {Preflight.Part.DEFINITION, Preflight.Part.BINDING, Preflight.Part.EXECUTOR};
        final Scenario bound;
        try { bound = definition.bindTarget(target.bind(definition.scenario().cluster())); }
        catch (IllegalArgumentException malformed) {
            return refuse(Preflight.Part.TARGET, "target.invalid", new ScenarioOutcome.Invalid(malformed.getMessage()), executed);
        }
        var targetInvalid = ScenarioValidation.validateTarget(bound);
        if (targetInvalid.isPresent()) return refuse(Preflight.Part.TARGET, "target.invalid", targetInvalid.orElseThrow(), executed);
        var whole = ScenarioValidation.validate(bound, StepScenarioRunner.withWorkload(driver(entry, executor, report -> {})));
        return whole.isPresent()
                ? refuse(Preflight.Part.DEFINITION, "definition.invalid", whole.orElseThrow(), Preflight.Part.BINDING, Preflight.Part.EXECUTOR, Preflight.Part.TARGET)
                : Optional.empty();
    }

    /** Walks the phases in order: the operation, then the readback it declares, then the checkpoint and the engine's resume. */
    static WorkloadDriver.Cooperative driver(Catalogue.Entry entry, PhaseExecutor executor, java.util.function.Consumer<WorkloadObservations> completed) {
        Objects.requireNonNull(entry);
        Objects.requireNonNull(completed);
        Objects.requireNonNull(executor);
        var checkpointNames = entry.phases().stream().map(Catalogue.Phase::checkpoint).filter(name -> !name.isEmpty()).collect(Collectors.toList());
        return new WorkloadDriver.Cooperative() {
            @Override public ClientProfile clientProfile() { return executor.clientProfile(); }

            @Override public WorkloadObservations run(studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints endpoints,
                    Checkpoints checkpoints) throws Exception {
                if (!checkpointNames.equals(checkpoints.names())) throw new IllegalStateException("selected checkpoints differ from the recipe's phases");
                var observations = new ArrayList<ReadbackReport.Observation>();
                try (var session = executor.open(endpoints)) {
                    var phases = entry.phases();
                    for (int i = 0; i < phases.size(); i++) {
                        if (Thread.currentThread().isInterrupted()) throw new InterruptedException("phase execution interrupted");
                        var phase = phases.get(i);
                        if (phase.operation() != Catalogue.Operation.READY)
                            session.perform(new PhaseExecutor.PhaseInputs(phase.operation(), entry.topic(), phase.records()));
                        if (phase.readback().isPresent()) {
                            var isolation = phase.readback().get().isolation();
                            var read = session.readback(new PhaseExecutor.ReadRequest(entry.topic(), isolation));
                            if (read == null) throw new WorkloadDriver.Rejected("the executor returned no readback for phase " + i);
                            observations.add(new ReadbackReport.Observation(i, isolation, read));
                        }
                        if (!phase.checkpoint().isEmpty()) checkpoints.checkpoint(phase.checkpoint());
                    }
                }
                if (Thread.currentThread().isInterrupted()) throw new InterruptedException("phase execution interrupted during cleanup");
                WorkloadObservations report = observations.isEmpty() ? new ExternalWorkloadControl.Done() : new ReadbackReport(observations);
                completed.accept(report);
                return report;
            }
        };
    }
}
