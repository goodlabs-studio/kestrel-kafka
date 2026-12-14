// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import studio.goodlabs.kafka.kestrel.application.port.Spi;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver;
import studio.goodlabs.kafka.kestrel.application.service.ExternalWorkloadControl;
import studio.goodlabs.kafka.kestrel.application.service.ScenarioValidation;
import studio.goodlabs.kafka.kestrel.application.service.StepScenarioRunner;
import studio.goodlabs.kafka.kestrel.domain.assertion.IntervalReport;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.scenario.PerformerRequirement;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.scenario.OperationRequest;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorBinding;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorReportContract;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.ElapsedIntervals;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;

/**
 * Composition-root wiring shared by {@link Kestrel} and the host, not a consumer scenario engine: the one admission and
 * the one actor driver of a hosted run, whether its {@link OperationBinding} is the managed executor KESTREL ships or a consumer's
 * own. The canonical runner still owns order, checkpoints, independent witnesses and the verdict; the binding only performs client
 * I/O and reports what it observed.
 */
@Spi
public final class ManagedActorExecution {
    private ManagedActorExecution() {}

    /**
     * How a binding is hosted. Every binding is handed the same, by the same path: requests that hold no expectation. A managed executor is installed by
     * the operator; a consumer-owned binding is the consumer's own, has the consumer's explicit choice for each intervention checkpoint, and a report of it
     * that the contract does not admit is the consumer's omission ({@code Invalid}), not a failure of the host.
     */
    record Hosting(boolean consumerOwned, List<ActorBinding.Intervention> interventions) {
        static final Hosting MANAGED = new Hosting(false, List.of());

        Hosting { interventions = List.copyOf(interventions); }

        ActorBinding.Intervention choice(String checkpoint) {
            return interventions.stream().filter(i -> i.checkpoint().equals(checkpoint)).findFirst().orElse(null);
        }
    }

    /** What the run records about its own lane: a checkpoint reached, a checkpoint resumed and an intervention receipt recorded. */
    public interface Lane {
        Lane SILENT = new Lane() {};
        default void arrived(String checkpoint) {}
        default void resumed(String checkpoint) {}
        default void interventionRecorded(String checkpoint) {}
    }

    /** What one run adds to a binding's context: its identity, the time it has and where its lane transitions are announced. */
    record RunContext(String runId, Duration bound, Lane lane) {
        static RunContext of(PortableScenario definition, Lane lane) {
            return new RunContext(UUID.randomUUID().toString(), definition.scenario().deadline(), lane);
        }
    }

    /**
     * Pure admission of the complete plan. No client, backend or process is opened. Invalid definitions and targets are
     * {@link ScenarioOutcome.Invalid}; a well-formed plan that the binding or the Java receipt vocabulary cannot execute,
     * or one that needs an intervention or barrier the binding does not declare, is {@link ScenarioOutcome.Unsupported} at PREFLIGHT.
     * Empty means no known refusal: not a verdict and not backend qualification.
     */
    public static Optional<ScenarioOutcome> validate(PortableScenario definition, ExecutionTarget target, OperationBinding binding) {
        return refusal(definition, target, binding, Hosting.MANAGED).map(Finding::outcome);
    }

    /**
     * The admission of a request whose binding is a consumer's own, for a host that runs it on behalf of a remote consumer (the same
     * admission {@code Kestrel.ScenarioAccess#preflight} applies to {@code operations(binding, interventions)}): a consumer's binding is handed
     * inputs only and has the consumer's explicit choice for every intervention checkpoint, so the host and the Java API judge alike.
     */
    public static Optional<ScenarioOutcome> validateConsumer(PortableScenario definition, ExecutionTarget target, OperationBinding binding,
            List<ActorBinding.Intervention> interventions) {
        return refusal(definition, target, binding, new Hosting(true, interventions)).map(Finding::outcome);
    }

    /**
     * The driver of a consumer's binding on behalf of a remote consumer: {@link #driver(ActorWorkload, OperationBinding, Consumer)} with the
     * consumer's inputs-only hosting, its explicit intervention choices, the run's identity and the {@code lane} that is told of each checkpoint
     * and intervention. The same engine, admission, cleanup order and judging as an in-process binding; there is no remote-specific runner.
     */
    public static WorkloadDriver.Cooperative consumerDriver(ActorWorkload plan, OperationBinding binding, List<ActorBinding.Intervention> interventions,
            String runId, Duration bound, Lane lane, Consumer<ActorReportContract.Completion> completed) {
        return driver(plan, binding, new Hosting(true, interventions), new RunContext(runId, bound, lane), completed);
    }

    /** The first refusal of the plan, with the part of the request it belongs to; {@code passed} are the parts already established. */
    record Finding(Preflight.Part part, String code, ScenarioOutcome outcome, Set<Preflight.Part> passed) {}

    private static Optional<Finding> found(Preflight.Part part, String code, ScenarioOutcome outcome, Preflight.Part... passed) {
        return Optional.of(new Finding(part, code, outcome, Set.of(passed)));
    }

    private static Optional<Finding> unsupported(String code, String detail, Preflight.Part... passed) {
        return found(Preflight.Part.EXECUTOR, code, new ScenarioOutcome.Unsupported(Set.of(), UnsupportedStage.PREFLIGHT, detail), passed);
    }

    /**
     * The scenario a hosted run executes on {@code target}: the definition bound to the target's cluster settings, and, when the plan has an exchange that addresses the controller
     * directly, the capability the backend must present for it ({@link CoreCapabilities#CONTROLLER_ENDPOINT}). The requirement is stated on the scenario the backend is asked about
     * and never on the definition, which keeps its digest; every hosted path (the Java facade, a remote bound run, a managed run) negotiates it through this one function.
     */
    public static Scenario bindTarget(PortableScenario definition, ExecutionTarget target) {
        return bindTarget(definition, target.bind(definition.scenario().cluster()));
    }

    /** The same, for a cluster whose settings the target has already been bound to (a remote host binds the target's endpoints and security itself). */
    public static Scenario bindTarget(PortableScenario definition, studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification cluster) {
        var bound = definition.bindTarget(cluster);
        if (definition.actorPlan().isEmpty() || PerformerRequirement.controllerEndpoints(definition.actorPlan().orElseThrow()).isEmpty()) return bound;
        var required = new java.util.LinkedHashSet<>(bound.requirements());
        required.add(new CapabilityRequirement(CoreCapabilities.CONTROLLER_ENDPOINT));
        return bound.withRequirements(required);
    }

    /** The one admission of a hosted run, in the order every caller sees: definition, typed plan, binding, target. */
    static Optional<Finding> refusal(PortableScenario definition, ExecutionTarget target, OperationBinding binding, Hosting hosting) {
        Objects.requireNonNull(definition);
        Objects.requireNonNull(target);
        Objects.requireNonNull(binding);
        Objects.requireNonNull(hosting);
        var invalid = ScenarioValidation.validate(definition);
        if (invalid.isPresent()) return found(Preflight.Part.DEFINITION, "definition.invalid", invalid.orElseThrow());
        if (definition.actorPlan().isEmpty())
            return found(Preflight.Part.BINDING, "binding.typed-plan-required",
                    new ScenarioOutcome.Invalid("a binding performs the operations of a typed actor plan"), Preflight.Part.DEFINITION);
        var plan = definition.actorPlan().orElseThrow();
        var before = new Preflight.Part[] {Preflight.Part.DEFINITION, Preflight.Part.BINDING};
        var capabilities = binding.capabilities();
        if (!definition.externalBarriers().isEmpty())
            return unsupported("executor.barriers-unsupported",
                    "the plan awaits external barriers " + new TreeSet<>(definition.externalBarriers())
                            + ", which no action of a plan signals, so a binding could signal one only by knowing the recipe; run it on the external lane (#361)", before);
        var checkpoints = plan.interventionCheckpoints();
        var chosen = hosting.interventions().stream().map(ActorBinding.Intervention::checkpoint).toList();
        if (!checkpoints.isEmpty()) {
            if (capabilities.interventions().isEmpty())
                return unsupported("executor.interventions-unsupported",
                        "the plan declares intervention checkpoints " + checkpoints + " at which the consumer acts on the system under test, and the binding declares no "
                                + "interventions: bind one that does with operations(binding, interventions...) (#361)", before);
            if (!checkpoints.equals(chosen))
                return found(Preflight.Part.BINDING, "binding.interventions-mismatch", new ScenarioOutcome.Invalid(
                        "the intervention choices " + chosen + " differ from the plan's checkpoints " + checkpoints
                                + ": each declared checkpoint needs exactly one explicit choice, in the plan's order"), Preflight.Part.DEFINITION);
            for (var choice : hosting.interventions()) {
                if (choice.mode() == ActorBinding.Mode.DIRECT_CONTROL)
                    return unsupported("executor.direct-control-unsupported", "checkpoint '" + choice.checkpoint()
                            + "' is bound to direct control, but a hosted run has no control lane for the consumer to act on: bind an intervention the binding performs, or use the external lane", before);
                if (!capabilities.interventions().contains(choice.actionId()))
                    return unsupported("executor.intervention-unsupported", "the binding does not declare the intervention '" + choice.actionId()
                            + "' bound to checkpoint '" + choice.checkpoint() + "'; it declares " + new TreeSet<>(capabilities.interventions()), before);
            }
        } else if (!chosen.isEmpty()) {
            return found(Preflight.Part.BINDING, "binding.interventions-mismatch", new ScenarioOutcome.Invalid(
                    "interventions are bound for checkpoints " + chosen + " the plan does not declare"), Preflight.Part.DEFINITION);
        }
        if (!ActorReportContract.supportsJava(plan))
            return unsupported("executor.receipt-vocabulary", "Java typed receipt vocabulary does not cover this actor plan", before);
        var request = OperationRequest.of(definition, target.security().orElse(definition.scenario().cluster().security()));
        var refusal = binding.unsupported(request, target);
        if (refusal.isPresent()) return unsupported("executor.unsupported", refusal.orElseThrow(), before);
        // The capability negotiation of the controller route: the binding's own reasons come first (it knows why it cannot perform an exchange), then the engine's, which is the same
        // for every binding: a plan that addresses the controller directly needs a performer that uses the endpoint the target presents.
        var needsController = request.requirements(PerformerRequirement.ControllerEndpoint.class);
        if (!needsController.isEmpty() && !capabilities.controllerEndpoint())
            return unsupported("executor.controller-endpoint-unsupported", "the plan addresses the controller directly (actions " + needsController.stream().map(r -> r.action().value()).toList()
                    + ") and the binding does not declare that it uses the controller endpoint the target presents: declare it with Capabilities.withControllerEndpoint()", before);
        var executed = new Preflight.Part[] {Preflight.Part.DEFINITION, Preflight.Part.BINDING, Preflight.Part.EXECUTOR};
        final Scenario bound;
        try { bound = bindTarget(definition, target); }
        catch (IllegalArgumentException malformed) {
            return found(Preflight.Part.TARGET, "target.invalid", new ScenarioOutcome.Invalid(malformed.getMessage()), executed);
        }
        var targetInvalid = ScenarioValidation.validateTarget(bound);
        if (targetInvalid.isPresent()) return found(Preflight.Part.TARGET, "target.invalid", targetInvalid.orElseThrow(), executed);
        var whole = ScenarioValidation.validate(bound, StepScenarioRunner.withWorkload(
                driver(plan, binding, hosting, RunContext.of(definition, Lane.SILENT), completion -> {})));
        return whole.isPresent()
                ? found(Preflight.Part.DEFINITION, "definition.invalid", whole.orElseThrow(), Preflight.Part.BINDING, Preflight.Part.EXECUTOR, Preflight.Part.TARGET)
                : Optional.empty();
    }

    /**
     * Canonical plan order, checkpoint coordination and receipt admission on the run-owned workload thread, for a managed executor. One
     * session owns every native or exact-wire resource; actions run under the ids the plan gave them. The actual completion is
     * validated against the plan before it is exposed, and delivered to {@code completed} only after the session has closed
     * successfully and the thread was never interrupted. A failed, partial or cancelled run never delivers a completion.
     */
    public static WorkloadDriver.Cooperative driver(ActorWorkload plan, OperationBinding binding, Consumer<ActorReportContract.Completion> completed) {
        return driver(plan, binding, Hosting.MANAGED, new RunContext(UUID.randomUUID().toString(), Duration.ofDays(1), Lane.SILENT), completed);
    }

    static WorkloadDriver.Cooperative driver(ActorWorkload plan, OperationBinding binding, Hosting hosting, RunContext run,
            Consumer<ActorReportContract.Completion> completed) {
        Objects.requireNonNull(plan);
        Objects.requireNonNull(binding);
        Objects.requireNonNull(hosting);
        Objects.requireNonNull(run);
        Objects.requireNonNull(completed);
        return new WorkloadDriver.Cooperative() {
            @Override public ClientProfile clientProfile() { return binding.clientProfile(); }

            @Override public WorkloadObservations run(studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints endpoints,
                    Checkpoints checkpoints) throws Exception {
                if (!plan.checkpoints().equals(checkpoints.names())) throw new IllegalStateException("selected checkpoints differ from actor plan");
                // The controller endpoint is handed only to a plan that needs it: a binding that was not asked for a direct exchange is never given a socket to the controller.
                var controller = PerformerRequirement.controllerEndpoints(plan).isEmpty() ? Optional.<studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints>empty() : checkpoints.controllerEndpoints();
                // The invariant of the negotiation: a plan that needs the controller is never opened with that requirement unsatisfied. A backend that advertised the capability
                // and presents no endpoint is broken, not unsupported: the run ends as an infrastructure error before the binding is invoked.
                if (!PerformerRequirement.controllerEndpoints(plan).isEmpty() && controller.isEmpty())
                    throw new IllegalStateException("the backend advertises session.controller-endpoint but presents no controller endpoint; the binding was not opened");
                var context = new OperationBinding.BindingContext() {
                    @Override public String runId() { return run.runId(); }
                    @Override public Clock clock() { return Clock.systemUTC(); }
                    @Override public Optional<studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints> controllerEndpoints() { return controller; }
                };
                long started = System.nanoTime();
                final ActorReportContract.Completion completion;
                var done = new ArrayList<ActionId>();
                var admittedClaims = new AdmittedClaims();
                var time = checkpoints.time();
                var intervals = new ArrayList<IntervalReport.Interval>();
                try (var session = binding.open(plan, endpoints, context)) {
                    for (var planned : plan.actions()) {
                        if (Thread.currentThread().isInterrupted()) throw new InterruptedException("actor execution interrupted");
                        var action = planned.action();
                        if (action instanceof ActorWorkload.Checkpoint checkpoint) {
                            var choice = hosting.choice(checkpoint.name());
                            if (choice != null) intervene(session, checkpoint.name(), choice, run, started);
                            run.lane().arrived(checkpoint.name());
                            checkpoints.checkpoint(checkpoint.name());
                            run.lane().resumed(checkpoint.name());
                        } else if (ElapsedIntervals.enginePerformed(action)) {
                            // The engine performs the bare interval itself, on the run's own clock; no binding is handed it and none can report it.
                            long requested = ElapsedIntervals.requestedMillis(action).orElseThrow();
                            long begin = time.nanoTime();
                            time.sleepUntil(begin + TimeUnit.MILLISECONDS.toNanos(requested));
                            intervals.add(measured(planned.id(), requested, time.nanoTime() - begin));
                        } else {
                            long begin = time.nanoTime();
                            session.execute(planned.id(), action);
                            // The receipt of the invocation is admitted as the invocation returns, as the host admits a remote binding's receipt as it arrives: a claim that is
                            // malformed, misattributed or missing for an action that must report one ends the run here and not at the end of the plan.
                            if (hosting.consumerOwned()) {
                                var snapshot = session.reports();
                                admittedInvocation(plan, planned.id(), snapshot);
                                try { admittedClaims.admit(snapshot); }
                                catch (IllegalArgumentException replaced) { throw new WorkloadDriver.Rejected(replaced.getMessage(), replaced); }
                            }
                            // An observation interval is performed by the binding and measured by the engine around the call: a binding that
                            // returns early cannot make the time pass by reporting that it did.
                            var requested = ElapsedIntervals.requestedMillis(action);
                            if (requested.isPresent()) intervals.add(measured(planned.id(), requested.getAsInt(), time.nanoTime() - begin));
                        }
                        done.add(planned.id());
                    }
                    if (Thread.currentThread().isInterrupted()) throw new InterruptedException("actor execution interrupted before completion");
                    // The terminal snapshot is held to the same append-only rule as every invocation's: the verdict never rests on an observation replaced after it was admitted.
                    var terminal = session.reports();
                    if (hosting.consumerOwned()) {
                        try { admittedClaims.admit(terminal); }
                        catch (IllegalArgumentException replaced) { throw new WorkloadDriver.Rejected(replaced.getMessage(), replaced); }
                    }
                    completion = admitted(plan, done, terminal, intervals, hosting);
                }
                if (Thread.currentThread().isInterrupted()) throw new InterruptedException("actor execution interrupted during cleanup");
                // The projection and the full typed completion are one admitted claim.
                completed.accept(completion);
                return completion.observations().orElseGet(ExternalWorkloadControl.Done::new);
            }
        };
    }

    /**
     * The intervention lifecycle at one checkpoint: INVOKED at most once, then RECEIPTED. Nothing here retries. A throw is the binding
     * failing (an infrastructure error naming the checkpoint and the cause); a missing or different receipt means the intervention was
     * not performed as bound, which is an omitted observation, so the run is {@code Invalid}. Either way the lane never advances.
     */
    private static void intervene(OperationBinding.Session session, String checkpoint, ActorBinding.Intervention choice, RunContext run,
            long startedNanos) throws InterruptedException {
        var remaining = run.bound().minusNanos(System.nanoTime() - startedNanos);
        final OperationBinding.InterventionReceipt receipt;
        try {
            receipt = session.intervene(new OperationBinding.InterventionContext(checkpoint, choice, run.runId(),
                    remaining.isNegative() ? Duration.ZERO : remaining));
        } catch (InterruptedException cancelled) {
            throw cancelled;
        } catch (Exception failed) {
            throw new IllegalStateException("intervention '" + choice.actionId() + "' at checkpoint '" + checkpoint + "' failed: "
                    + failed.getClass().getSimpleName() + (failed.getMessage() == null ? "" : ": " + failed.getMessage()), failed);
        }
        if (receipt == null || !choice.equals(receipt.choice()))
            throw new WorkloadDriver.Rejected("intervention '" + choice.actionId() + "' at checkpoint '" + checkpoint
                    + "' was not performed as bound: the binding returned " + (receipt == null ? "no receipt" : "a receipt for " + receipt.choice()));
        run.lane().interventionRecorded(checkpoint);
    }

    /**
     * The engine's measurement of one interval action. An interval that ended before the time the plan declared is an obligation the performer did
     * not meet, however it reports itself: the run is {@code Invalid}, never a pass. The measurement is the engine's own, so a binding cannot supply it.
     */
    private static IntervalReport.Interval measured(ActionId action, long requestedMillis, long elapsedNanos) {
        long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(elapsedNanos);
        if (elapsedNanos < TimeUnit.MILLISECONDS.toNanos(requestedMillis))
            throw new WorkloadDriver.Rejected("action '" + action + "' declares an interval of " + requestedMillis + " ms and the engine measured " + elapsedMillis
                    + " ms between invoking it and its completion: an elapsed-time obligation is measured by the engine and cannot be met by reporting it");
        return new IntervalReport.Interval(action, requestedMillis, elapsedMillis);
    }

    /** Admits the claims the binding holds so far against the prefix of the plan up to the invocation that just returned: the admission the host makes of a remote binding's receipt. */
    private static void admittedInvocation(ActorWorkload plan, ActionId invoked, List<WorkloadObservations> reports) {
        try {
            ActorReportContract.admit(plan, invoked, Objects.requireNonNull(reports, "the binding returned no report list"));
        } catch (IllegalArgumentException | NullPointerException inadmissible) {
            throw new WorkloadDriver.Rejected(inadmissible.getMessage(), inadmissible);
        }
    }

    /**
     * Admits what the binding reported against the plan, then adds the engine's own interval measurements to the completion. A consumer's binding
     * that omits or misattributes a receipt makes the run {@code Invalid}; an interval report is never part of what a binding may report.
     */
    private static ActorReportContract.Completion admitted(ActorWorkload plan, List<ActionId> done, List<WorkloadObservations> reports,
            List<IntervalReport.Interval> intervals, Hosting hosting) {
        try {
            var completion = new ActorReportContract.Completion(done, plan.actors().stream().map(ActorWorkload.Actor::id).toList(),
                    Objects.requireNonNull(reports, "the binding returned no report list"));
            ActorReportContract.validateJava(plan, completion);
            if (intervals.isEmpty()) return completion;
            var all = new ArrayList<>(completion.reports());
            all.add(new IntervalReport(intervals));
            return new ActorReportContract.Completion(done, completion.actors(), all);
        } catch (IllegalArgumentException | NullPointerException inadmissible) {
            if (hosting.consumerOwned()) throw new WorkloadDriver.Rejected(inadmissible.getMessage(), inadmissible);
            throw inadmissible;
        }
    }
}
