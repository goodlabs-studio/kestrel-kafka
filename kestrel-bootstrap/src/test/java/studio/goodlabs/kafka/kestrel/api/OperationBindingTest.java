// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.api.OperationBinding.Capabilities;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.outcome.FailureReason;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.scenario.OperationRequest;
import studio.goodlabs.kafka.kestrel.domain.scenario.PerformerRequirement;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorBinding;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorReadAdmission;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.domain.scenario.PlanBuilder;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.scenario.WorkloadContract;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;

/**
 * The operation-binding contract (#525 S7, consolidation design 8.2 and 8.3), against a lifecycle double backend: KESTREL invokes the
 * operations a binding declares in the plan's sequence with inputs only, admits what the binding reports, runs an intervention at most
 * once at its checkpoint and judges the result; a binding that omits, contradicts, fails or hangs is never a pass. No Kafka client is
 * involved: the binding below is a script, the point being what the engine does with it.
 */
class OperationBindingTest {
    private static final Duration BOUND = Duration.ofSeconds(30);
    private static final ActorBinding.Intervention FLUSH = new ActorBinding.Intervention("cut", ActorBinding.Mode.EXTERNAL, "flush-cache");
    private static final ActorReadReport.ObservedRecord SENT = new ActorReadReport.ObservedRecord("plain", 0, 0, null, "v");

    /** open, send, pause at "cut", read back, close: the operations of a recipe the binding below knows nothing about. */
    private static PortableScenario definition(Duration deadline, List<String> interventions) {
        return definition(deadline, interventions, studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle.Outcome.ACKNOWLEDGED);
    }

    /** The same experiment, stating what the send is required to have done: acknowledged, or failed. */
    private static PortableScenario definition(Duration deadline, List<String> interventions, studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle.Outcome sendOutcome) {
        return definition(deadline, interventions, sendOutcome, List.of());
    }

    /** The same recipe with {@code between} performed after the send and before the checkpoint. */
    private static PortableScenario definition(Duration deadline, List<String> interventions, List<ActorWorkload.Action> between) {
        return definition(deadline, interventions, studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle.Outcome.ACKNOWLEDGED, between);
    }

    private static PortableScenario definition(Duration deadline, List<String> interventions, studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle.Outcome sendOutcome,
            List<ActorWorkload.Action> between) {
        var spec = new ClusterSpecification(1, List.of(new TopicSpec("plain", 1)), KafkaTarget.of(4, 1));
        var actions = new java.util.ArrayList<ActorWorkload.Action>(List.of(
                new ActorWorkload.Open("writer"),
                new ActorWorkload.Produce("writer", List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(0), "v")))));
        actions.addAll(between);
        actions.addAll(List.of(
                new ActorWorkload.Checkpoint("cut"),
                new ActorWorkload.Readback(ReadIsolation.READ_UNCOMMITTED, List.of(new ActorWorkload.ReadExtent(0, 1))),
                new ActorWorkload.Close("writer")));
        var plan = PlanBuilder.generated("plain", List.of(ActorWorkload.Actor.producer("writer", 1)), actions, interventions);
        var steps = List.<Step>of(new Step.StartWorkload(), new Step.AwaitWorkloadCheckpoint("cut"), new Step.ResumeWorkload("cut"), new Step.AwaitWorkload());
        var scenario = new Scenario("operation-binding", spec, Set.of(), steps, List.of(new studio.goodlabs.kafka.kestrel.domain.scenario.ReadExpectations()
                        .readback(studio.goodlabs.kafka.kestrel.domain.identity.ActionRef.generated(4 + between.size()), ReadIsolation.READ_UNCOMMITTED, List.of(new Catalogue.ExpectedRecord(0, 0, null, "v"))).oracle("plain").orElseThrow(),
                new studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle(List.of(new studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle.Expected(
                        studio.goodlabs.kafka.kestrel.domain.identity.ActionRef.generated(2), sendOutcome)))), deadline);
        return new PortableScenario(scenario, new WorkloadContract.ActorPlan(plan));
    }

    private static PortableScenario definition() { return definition(Duration.ofSeconds(20), List.of()); }

    /** What a binding does at one point: perform normally, fail, hang or report something else. */
    private enum Behaviour { NORMAL, THROW, HANG }

    private static class Script implements OperationBinding {
        final List<String> calls = new CopyOnWriteArrayList<>();
        final List<ActorWorkload.Action> handed = new CopyOnWriteArrayList<>();
        final List<OperationBinding.InterventionContext> interventions = new CopyOnWriteArrayList<>();
        final AtomicInteger opened = new AtomicInteger(), closed = new AtomicInteger();
        /** The controller endpoint each open was handed. */
        final List<Optional<BootstrapEndpoints>> controllers = new CopyOnWriteArrayList<>();
        final CountDownLatch entered = new CountDownLatch(1);
        Behaviour operation = Behaviour.NORMAL, intervention = Behaviour.NORMAL;
        Capabilities capabilities = Capabilities.performing(ActorWorkload.Open.class, ActorWorkload.Produce.class, ActorWorkload.Readback.class,
                ActorWorkload.Close.class).intervening("flush-cache");
        /** What the binding reports it read; null reports no read at all. */
        List<ActorReadReport.ObservedRecord> read = List.of(SENT);
        ActionId readAs;
        /** What it returns from an intervention: its own choice, nothing, or another choice. */
        ActorBinding.Intervention receipt = FLUSH;
        boolean nullReceipt;
        /** Performs sends but reports none: the operation was, as far as KESTREL can tell, skipped. */
        boolean skipSends;
        /** Reports every send as failed with the error the product saw: an honest observation the definition judges. */
        boolean failSends;
        /** Replaces the send it was admitted for with a different observation of it at a later invocation. */
        boolean rewritesAdmittedSend;
        /** The replacement is made only in the snapshot read once the plan has completed. */
        boolean rewritesOnlyAtCompletion;
        int snapshots;
        /** The invocations of the plan the engine reads a snapshot after (open, produce, readback, close): the next snapshot is the terminal one. */
        final int definitionActions = 4;

        @Override public ClientProfile clientProfile() { return ExternalRunCases.CLIENT; }
        @Override public Capabilities capabilities() { return capabilities; }
        @Override public Session open(ActorWorkload plan, BootstrapEndpoints endpoints, BindingContext context) {
            opened.incrementAndGet();
            controllers.add(context.controllerEndpoints());
            assertNotEquals("", context.runId());
            return new Session() {
                ActionId readId;
                final List<studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport.Receipt> sent = new java.util.ArrayList<>();
                @Override public void execute(ActionId id, ActorWorkload.Action inputs) throws Exception {
                    calls.add(id.value() + ":" + inputs.getClass().getSimpleName());
                    handed.add(inputs);
                    entered.countDown();
                    if (inputs instanceof ActorWorkload.Readback) readId = id;
                    // the defect: at a later invocation the binding replaces the send it was already admitted for with another observation of the same send
                    if (rewritesAdmittedSend && !rewritesOnlyAtCompletion && inputs instanceof ActorWorkload.Readback && !sent.isEmpty()) {
                        var earlier = (studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport.Produced) sent.remove(0);
                        sent.add(new studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport.Produced(earlier.action(), earlier.actor(),
                                earlier.acks().stream().map(a -> new studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport.Ack(a.topic(), a.partition(), a.offset() + 1, a.key(), a.value(), a.error())).toList()));
                    }
                    if (operation == Behaviour.THROW && inputs instanceof ActorWorkload.Produce) throw new IllegalStateException("the product failed to send");
                    if (operation == Behaviour.HANG && inputs instanceof ActorWorkload.Produce) new CountDownLatch(1).await();
                    // The receipt of a send: what the product saw, record by record. A claim; the log is the evidence.
                    if (!skipSends && inputs instanceof ActorWorkload.Produce produce) sent.add(new studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport.Produced(id, produce.actor(),
                            produce.records().stream().map(r -> new studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport.Ack(plan.topic(), 0, failSends ? -1 : 0, r.key(), r.value(),
                                    failSends ? "the broker did not answer" : "")).toList()));
                }
                @Override public InterventionReceipt intervene(InterventionContext context) throws Exception {
                    interventions.add(context);
                    if (intervention == Behaviour.THROW) throw new IllegalStateException("the product could not flush");
                    return nullReceipt ? null : new InterventionReceipt(receipt);
                }
                @Override public List<WorkloadObservations> reports() {
                    var reports = new java.util.ArrayList<WorkloadObservations>();
                    // the replacement made ONLY in the snapshot read after the last invocation returned (the one the completion rests on)
                    var visible = new java.util.ArrayList<>(sent);
                    if (rewritesOnlyAtCompletion && ++snapshots > definitionActions && !visible.isEmpty()) {
                        var earlier = (studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport.Produced) visible.remove(0);
                        visible.add(new studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport.Produced(earlier.action(), earlier.actor(),
                                earlier.acks().stream().map(a -> new studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport.Ack(a.topic(), a.partition(), a.offset() + 1, a.key(), a.value(), a.error())).toList()));
                    }
                    if (!visible.isEmpty()) reports.add(new studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport(visible));
                    // a claim is made when its operation completes: before the readback ran there is none (the engine reads the snapshot as each invocation returns)
                    if (read != null && (readId != null || readAs != null)) reports.add(new ActorReadReport(List.of(new ActorReadReport.Read(readAs != null ? readAs : readId, ActorReadReport.Kind.READBACK,
                            ReadIsolation.READ_UNCOMMITTED, 0, read))));
                    return reports;
                }
                @Override public void close() { closed.incrementAndGet(); }
            };
        }
    }

    private interface Body { void run(Kestrel kestrel, ExternalRunCases.Provider backend, ExecutionTarget target) throws Exception; }

    private static void withKestrel(Body body) throws Exception {
        var backend = new ExternalRunCases.Provider();
        try (var registry = BackendRegistry.of(List.of(backend)); var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            body.run(kestrel, backend, ExecutionTarget.of(backend.name()));
        }
    }

    private static ScenarioOutcome run(Kestrel kestrel, ExecutionTarget target, PortableScenario definition, Script binding, ActorBinding.Intervention... choices)
            throws Exception {
        return kestrel.scenarios().run(ExecutionRequest.of(definition).on(target).operations(binding, choices), BOUND).scenario().outcome();
    }

    @Test void theEngineInvokesTheDeclaredOperationsInThePlansSequenceWithInputsOnlyAndJudgesTheReceipt() throws Exception {
        withKestrel((kestrel, backend, target) -> {
            var binding = new Script();
            var result = kestrel.scenarios().run(ExecutionRequest.of(definition()).on(target)
                    .policy(RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE)).operations(binding), BOUND);
            assertInstanceOf(ScenarioOutcome.Passed.class, result.scenario().outcome());
            // The engine owns the sequence: four operations, in order, none for the checkpoint it stops at itself.
            assertEquals(4, binding.calls.size());
            assertTrue(binding.calls.get(0).endsWith(":Open") && binding.calls.get(1).endsWith(":Produce") && binding.calls.get(2).endsWith(":Readback")
                    && binding.calls.get(3).endsWith(":Close"), binding.calls.toString());
            // The binding is told to read, never what the engine expects to find.
            var readback = (ActorWorkload.Readback) binding.handed.get(2);
            assertEquals(ReadIsolation.READ_UNCOMMITTED, readback.isolation());
            assertEquals(List.of(new ActorWorkload.ReadExtent(0, 1)), readback.extent(), "the binding was told how much to read and never what the records must be");
            assertEquals(definition().actorPlan().orElseThrow().actions().get(3).action(), readback, "the action is handed as the plan states it: a request holds no expectation to clear");
            assertEquals(1, binding.opened.get());
            assertEquals(1, binding.closed.get());
            assertTrue(result.report().isPresent() && result.judgedEvidence().isPresent());
        });
    }

    /** A bare wait is the engine's: it is admitted without any capability of the binding, never invoked on it, and its measured time is in the evidence. */
    @Test void aBareWaitIsPerformedByTheEngineSoTheBindingNeedsNoCapabilityForItAndIsNeverInvokedForIt() throws Exception {
        withKestrel((kestrel, backend, target) -> {
            var binding = new Script();
            var definition = definition(Duration.ofSeconds(20), List.of(), List.of(new ActorWorkload.WaitInterval(200)));
            assertTrue(binding.unsupported(OperationRequest.of(definition), target).isEmpty(), "a binding is asked to perform operations, and a wait is not one");
            var result = kestrel.scenarios().run(ExecutionRequest.of(definition).on(target).operations(binding), BOUND);
            assertInstanceOf(ScenarioOutcome.Passed.class, result.scenario().outcome());
            assertEquals(4, binding.calls.size(), "open, send, read back, close: the wait is not among them: " + binding.calls);
            assertTrue(binding.calls.stream().noneMatch(call -> call.contains("WaitInterval")), binding.calls.toString());
            var report = (studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservationBundle) result.report().orElseThrow();
            var intervals = report.find(studio.goodlabs.kafka.kestrel.domain.assertion.IntervalReport.class).orElseThrow().intervals();
            assertEquals(1, intervals.size());
            assertEquals(200, intervals.get(0).requestedMillis());
            assertTrue(intervals.get(0).elapsedMillis() >= 200, "the engine measured the wait on the run's own (here real) clock: " + intervals);
        });
    }

    @Test void aContradictoryObservationIsFailedOnKestrelsOwnJudgmentNeverPassed() throws Exception {
        withKestrel((kestrel, backend, target) -> {
            var binding = new Script();
            binding.read = List.of(new ActorReadReport.ObservedRecord("plain", 0, 0, null, "something else"));
            var outcome = run(kestrel, target, definition(), binding);
            assertInstanceOf(ScenarioOutcome.Failed.class, outcome);
            assertEquals(1, binding.closed.get());
        });
    }

    @Test void aBindingThatReturnsNoReceiptForARequiredObservationMakesTheRunInvalid() throws Exception {
        withKestrel((kestrel, backend, target) -> {
            var binding = new Script();
            binding.read = null;
            assertInstanceOf(ScenarioOutcome.Invalid.class, run(kestrel, target, definition(), binding));
            assertEquals(1, binding.closed.get());
        });
    }

    @Test void aBindingThatSkipsASendIsInvalidNotPassedEvenWhenItsReadbackIsExactlyWhatWasDeclared() throws Exception {
        withKestrel((kestrel, backend, target) -> {
            var binding = new Script();
            binding.skipSends = true;
            var invalid = assertInstanceOf(ScenarioOutcome.Invalid.class, run(kestrel, target, definition(), binding));
            assertTrue(invalid.toString().contains("Produce"), "the refusal names the operation that was skipped: " + invalid);
            // the receipt of an invocation is admitted as the invocation returns, as the host admits a remote binding's: the run ended at the send and never performed the readback after it
            assertTrue(binding.calls.stream().noneMatch(call -> call.endsWith(":Readback")), "the run ended at the invocation that lacks its receipt: " + binding.calls);
            assertEquals(1, binding.closed.get());
        });
    }

    @Test void aFailedAcknowledgementIsAdmittedAsTheProductsObservationAndJudgedAgainstWhatTheDefinitionRequires() throws Exception {
        var required = studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle.Outcome.ACKNOWLEDGED;
        var expectedToFail = studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle.Outcome.FAILED;
        withKestrel((kestrel, backend, target) -> {
            var binding = new Script();
            binding.failSends = true;
            // required to be acknowledged: the failure is admitted (the run is not Invalid) and is the experiment's Failed
            var failed = assertInstanceOf(ScenarioOutcome.Failed.class, run(kestrel, target, definition(Duration.ofSeconds(20), List.of(), required), binding));
            assertTrue(failed.toString().contains("required client operation outcomes") && failed.toString().contains("the broker did not answer"), failed.toString());
            // expected to fail: the same observation satisfies a definition that says a failed send is the point
            var failing = new Script();
            failing.failSends = true;
            assertInstanceOf(ScenarioOutcome.Passed.class, run(kestrel, target, definition(Duration.ofSeconds(20), List.of(), expectedToFail), failing));
            // and an acknowledged send violates it
            assertInstanceOf(ScenarioOutcome.Failed.class, run(kestrel, target, definition(Duration.ofSeconds(20), List.of(), expectedToFail), new Script()));
        });
    }

    @Test void aReceiptAttributedToAnotherActionIsInadmissibleAndTheRunInvalid() throws Exception {
        withKestrel((kestrel, backend, target) -> {
            var binding = new Script();
            binding.readAs = ActionId.generated(99);
            var outcome = run(kestrel, target, definition(), binding);
            assertInstanceOf(ScenarioOutcome.Invalid.class, outcome);
            assertTrue(((ScenarioOutcome.Invalid) outcome).detail().contains("receipt"), outcome.toString());
        });
    }

    @Test void aBindingThatThrowsIsAnInfrastructureErrorNamingTheCauseAndIsCleanedUp() throws Exception {
        withKestrel((kestrel, backend, target) -> {
            var binding = new Script();
            binding.operation = Behaviour.THROW;
            var outcome = run(kestrel, target, definition(), binding);
            assertInstanceOf(ScenarioOutcome.InfrastructureError.class, outcome);
            assertTrue(outcome.toString().contains("the product failed to send"), outcome.toString());
            assertEquals(1, binding.closed.get());
            assertEquals(2, binding.calls.size(), "the lane never advanced past the failure");
        });
    }

    @Test void aBindingThatHangsIsBoundedByTheRunDeadlineAndNeverPasses() throws Exception {
        withKestrel((kestrel, backend, target) -> {
            var binding = new Script();
            binding.operation = Behaviour.HANG;
            // The run's own deadline is the bound; a real, short one, since a hang is what is being bounded.
            var outcome = run(kestrel, target, definition(Duration.ofSeconds(2), List.of()), binding);
            var failed = assertInstanceOf(ScenarioOutcome.Failed.class, outcome);
            assertEquals(FailureReason.DEADLINE_EXCEEDED, failed.reason());
            assertEquals(1, binding.closed.get(), "the hung session was interrupted and released");
        });
    }

    @Test void aBindingThatDoesNotDeclareAnOperationIsUnsupportedAtPreflightBeforeAnythingIsProvisioned() throws Exception {
        withKestrel((kestrel, backend, target) -> {
            var binding = new Script();
            binding.capabilities = Capabilities.performing(ActorWorkload.Open.class, ActorWorkload.Close.class, ActorWorkload.Readback.class);
            var request = ExecutionRequest.of(definition()).on(target).operations(binding);
            var preflight = kestrel.scenarios().preflight(request, Preflight.Depth.STRUCTURAL);
            var refusal = assertInstanceOf(ScenarioOutcome.Unsupported.class, preflight.refusal().orElseThrow());
            assertEquals(UnsupportedStage.PREFLIGHT, refusal.stage());
            assertEquals(Preflight.Status.REFUSED, preflight.executor().status());
            var diagnostic = preflight.executor().diagnostics().get(0);
            assertEquals("executor.unsupported", diagnostic.code());
            assertTrue(diagnostic.message().contains("Produce"), "the refusal names what is missing: " + diagnostic.message());
            // A start ends in the same outcome, with no cluster and no client.
            assertInstanceOf(ScenarioOutcome.Unsupported.class, run(kestrel, target, definition(), binding));
            assertEquals(0, backend.created.get());
            assertEquals(0, binding.opened.get());
        });
    }

    /** One administration exchange that addresses the controller directly, bypassing the target the binding's own clients use: the only operation the plan has. */
    private static PortableScenario directController() {
        var plan = new PlanBuilder();
        plan.add("open", new ActorWorkload.Open("admin"));
        var create = plan.add("create", new ActorWorkload.TopicAdmin("admin", ActorWorkload.TopicAdminKind.CREATE, List.of(new ActorWorkload.TopicAdminResource("fresh", 1, "", "")), 20_000, true,
                ActorWorkload.AdminRoute.DIRECT_CONTROLLER, java.util.OptionalInt.of(7)));
        plan.add("close", new ActorWorkload.Close("admin"));
        var workload = plan.build("plain", List.of(ActorWorkload.Actor.wire("admin")));
        return ScenarioBuilder.named("direct-controller").cluster(new ClusterSpecification(1, List.of(new TopicSpec("plain", 1)), KafkaTarget.of(4, 1)))
                .steps(new Step.StartWorkload(), new Step.AwaitWorkload())
                .assertions(new studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle(List.of(new studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle.TopicVerdicts(create,
                        List.of(new studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle.TopicVerdict("fresh", 0, Optional.empty()))))))
                .deadline(Duration.ofSeconds(20)).buildPortable(workload);
    }

    private static final Capabilities ADMINISTERING = Capabilities.performing(ActorWorkload.Open.class, ActorWorkload.TopicAdmin.class, ActorWorkload.Close.class);

    @Test void aPlanThatNeedsTheControllerIsRefusedAtPreflightWhenTheBindingDoesNotDeclareTheRouteBeforeAnythingIsProvisioned() throws Exception {
        withKestrel((kestrel, backend, target) -> {
            backend.controller = Optional.of(new BootstrapEndpoints(List.of("controller:9093")));
            var binding = new Script();
            binding.capabilities = ADMINISTERING;
            var preflight = kestrel.scenarios().preflight(ExecutionRequest.of(directController()).on(target).operations(binding), Preflight.Depth.STRUCTURAL);
            var refusal = assertInstanceOf(ScenarioOutcome.Unsupported.class, preflight.refusal().orElseThrow());
            assertEquals(UnsupportedStage.PREFLIGHT, refusal.stage());
            var diagnostic = preflight.executor().diagnostics().get(0);
            assertEquals("executor.controller-endpoint-unsupported", diagnostic.code());
            assertTrue(diagnostic.message().contains("create"), "the refusal names the action that needs the controller: " + diagnostic.message());
            assertInstanceOf(ScenarioOutcome.Unsupported.class, run(kestrel, target, directController(), binding));
            assertEquals(0, backend.started.get());
            assertEquals(0, binding.opened.get());
        });
    }

    @Test void aPlanThatNeedsTheControllerIsRefusedAtPreflightOnATargetThatPresentsNoneBeforeAnySessionIsStarted() throws Exception {
        withKestrel((kestrel, backend, target) -> {
            var binding = new Script();
            binding.capabilities = ADMINISTERING.withControllerEndpoint();
            var request = ExecutionRequest.of(directController()).on(target).operations(binding);
            assertTrue(kestrel.scenarios().preflight(request, Preflight.Depth.STRUCTURAL).refusal().isEmpty(), "the binding declares the route: only the target can refuse");
            var preflight = kestrel.scenarios().preflight(request, Preflight.Depth.TARGET);
            var refusal = assertInstanceOf(ScenarioOutcome.Unsupported.class, preflight.refusal().orElseThrow());
            assertEquals(UnsupportedStage.PREFLIGHT, refusal.stage());
            assertEquals(Set.of(studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities.CONTROLLER_ENDPOINT), refusal.missing());
            assertEquals("target.controller-endpoint-unavailable", preflight.target().diagnostics().get(0).code());
            assertInstanceOf(ScenarioOutcome.Unsupported.class, run(kestrel, target, directController(), binding));
            assertEquals(0, backend.started.get(), "no session was started for a plan the target cannot serve");
            assertEquals(0, binding.opened.get());
        });
    }

    @Test void aTargetThatPresentsAControllerEndpointHandsItToTheBindingThroughTheOpenAndOnlyWhenThePlanNeedsIt() throws Exception {
        withKestrel((kestrel, backend, target) -> {
            backend.controller = Optional.of(new BootstrapEndpoints(List.of("controller:9093")));
            var binding = new Script();
            binding.capabilities = ADMINISTERING.withControllerEndpoint();
            var request = ExecutionRequest.of(directController()).on(target).operations(binding);
            assertTrue(kestrel.scenarios().preflight(request, Preflight.Depth.TARGET).refusal().isEmpty());
            run(kestrel, target, directController(), binding); // the script reports nothing, so the run ends Invalid: what matters here is what the open was handed
            assertEquals(List.of(Optional.of(new BootstrapEndpoints(List.of("controller:9093")))), binding.controllers);
            // a plan that does not need it is handed none, whatever the target presents
            var plain = new Script();
            assertInstanceOf(ScenarioOutcome.Passed.class, run(kestrel, target, definition(), plain));
            assertEquals(List.of(Optional.empty()), plain.controllers);
        });
    }

    @Test void aBackendThatAdvertisesTheControllerEndpointAndPresentsNoneIsAnInfrastructureErrorAndTheBindingIsNeverOpened() throws Exception {
        withKestrel((kestrel, backend, target) -> {
            backend.advertisesControllerWithoutOne = true;
            var binding = new Script();
            binding.capabilities = ADMINISTERING.withControllerEndpoint();
            var outcome = run(kestrel, target, directController(), binding);
            assertInstanceOf(ScenarioOutcome.InfrastructureError.class, outcome);
            assertEquals(0, binding.opened.get(), "a binding is never invoked with an unsatisfied connection requirement");
            assertTrue(binding.calls.isEmpty());
        });
    }

    @Test void aCumulativeSnapshotCannotRetrospectivelyReplaceAnObservationTheEngineAlreadyAdmitted() throws Exception {
        withKestrel((kestrel, backend, target) -> {
            var honest = new Script();
            assertInstanceOf(ScenarioOutcome.Passed.class, run(kestrel, target, definition(), honest));
            var rewriting = new Script();
            rewriting.rewritesAdmittedSend = true;
            var outcome = assertInstanceOf(ScenarioOutcome.Invalid.class, run(kestrel, target, definition(), rewriting));
            assertTrue(outcome.detail().contains("replaced a claim"), outcome.detail());
        });
    }

    @Test void aReplacementMadeOnlyInTheTerminalSnapshotNeverInfluencesTheVerdict() throws Exception {
        withKestrel((kestrel, backend, target) -> {
            var rewriting = new Script();
            rewriting.rewritesAdmittedSend = true;
            rewriting.rewritesOnlyAtCompletion = true;
            var outcome = assertInstanceOf(ScenarioOutcome.Invalid.class, run(kestrel, target, definition(), rewriting));
            assertTrue(outcome.detail().contains("replaced a claim"), outcome.detail());
        });
    }

    @Test void aPlanThatNeedsInterventionsIsRefusedWhenTheBindingDeclaresNoneOrNotTheOneChosenOrTheChoiceIsMissing() throws Exception {
        withKestrel((kestrel, backend, target) -> {
            var intervening = definition(Duration.ofSeconds(20), List.of("cut"));
            var none = new Script();
            none.capabilities = Capabilities.performing(ActorWorkload.Open.class, ActorWorkload.Produce.class, ActorWorkload.Readback.class, ActorWorkload.Close.class);
            var noneRefusal = kestrel.scenarios().preflight(ExecutionRequest.of(intervening).on(target).operations(none, FLUSH));
            assertEquals("executor.interventions-unsupported", noneRefusal.executor().diagnostics().get(0).code());
            assertInstanceOf(ScenarioOutcome.Unsupported.class, noneRefusal.refusal().orElseThrow());

            var other = new Script();
            var chosenOther = new ActorBinding.Intervention("cut", ActorBinding.Mode.EXTERNAL, "restart-service");
            var otherRefusal = kestrel.scenarios().preflight(ExecutionRequest.of(intervening).on(target).operations(other, chosenOther));
            assertEquals("executor.intervention-unsupported", otherRefusal.executor().diagnostics().get(0).code());
            assertTrue(otherRefusal.executor().diagnostics().get(0).message().contains("restart-service"));

            var direct = new ActorBinding.Intervention("cut", ActorBinding.Mode.DIRECT_CONTROL, "");
            assertEquals("executor.direct-control-unsupported",
                    kestrel.scenarios().preflight(ExecutionRequest.of(intervening).on(target).operations(other, direct)).executor().diagnostics().get(0).code());

            var unchosen = kestrel.scenarios().preflight(ExecutionRequest.of(intervening).on(target).operations(other));
            assertEquals("binding.interventions-mismatch", unchosen.binding().diagnostics().get(0).code());
            assertInstanceOf(ScenarioOutcome.Invalid.class, unchosen.refusal().orElseThrow());

            var undeclared = kestrel.scenarios().preflight(ExecutionRequest.of(definition()).on(target).operations(other, FLUSH));
            assertEquals("binding.interventions-mismatch", undeclared.binding().diagnostics().get(0).code());
            assertEquals(0, backend.created.get());
            assertEquals(0, other.opened.get() + none.opened.get());
        });
    }

    /**
     * A binding is never handed the experiment (#525, S21): its admission is asked about the operations and the actors that perform them, the capabilities the
     * experiment needs of its performer (derived by the engine, typed) and the execution context, and nothing else. It cannot read what the experiment requires of
     * any observation, so it cannot make an expectation true by reporting it.
     */
    @Test void aBindingIsAskedAboutTheOperationsAndTheRequirementsOfTheExperimentAndNeverHandedItsDefinition() throws Exception {
        withKestrel((kestrel, backend, target) -> {
            var asked = new java.util.ArrayList<OperationRequest>();
            var binding = new Script() {
                @Override public Optional<String> unsupported(OperationRequest request, ExecutionTarget t) { asked.add(request); return super.unsupported(request, t); }
            };
            var definition = definition();
            var result = kestrel.scenarios().run(ExecutionRequest.of(definition).on(target).operations(binding), BOUND);
            assertInstanceOf(ScenarioOutcome.Passed.class, result.scenario().outcome());
            assertEquals(1, asked.size());
            assertEquals(definition.actorPlan().orElseThrow(), asked.get(0).plan(), "the operations, as inputs");
            assertEquals(PerformerRequirement.of(definition), asked.get(0).requirements(), "what the experiment needs of its performer, derived by the engine");
            // nothing a binding is asked about can reach the experiment's statements: the request names no scenario, assertion or step
            for (var component : OperationRequest.class.getRecordComponents())
                assertTrue(!studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario.class.isAssignableFrom(component.getType())
                        && !studio.goodlabs.kafka.kestrel.domain.scenario.Scenario.class.isAssignableFrom(component.getType()), component.getName());
        });
    }

    @Test void aPlanThatAwaitsAnExternalBarrierIsRefusedBecauseNoActionOfAPlanSignalsOne() throws Exception {
        withKestrel((kestrel, backend, target) -> {
            var binding = new Script();
            binding.capabilities = Capabilities.performing(ActorWorkload.Open.class, ActorWorkload.Close.class, ActorWorkload.ProtocolProbePair.class).intervening("test-intervention");
            var refusal = kestrel.scenarios().preflight(ExecutionRequest.of(ExternalRunCases.definition()).on(target)
                    .operations(binding, ExternalRunCases.RECEIPT));
            assertEquals("executor.barriers-unsupported", refusal.executor().diagnostics().get(0).code());
        });
    }

    @Test void aDeclaredInterventionIsInvokedOnceAtItsCheckpointWithTheRunsIdentityAndItsReceiptIsRecorded() throws Exception {
        withKestrel((kestrel, backend, target) -> {
            var binding = new Script();
            var intervening = definition(Duration.ofSeconds(20), List.of("cut"));
            try (var run = kestrel.scenarios().start(ExecutionRequest.of(intervening).on(target).operations(binding, FLUSH))) {
                var result = run.await(BOUND);
                assertInstanceOf(ScenarioOutcome.Passed.class, result.scenario().outcome());
                assertEquals(1, binding.interventions.size(), "an intervention is invoked at most once");
                var context = binding.interventions.get(0);
                assertEquals("cut", context.checkpoint());
                assertEquals(FLUSH, context.choice());
                assertNotEquals("", context.runId());
                assertTrue(context.bound().compareTo(Duration.ofSeconds(20)) <= 0 && !context.bound().isNegative());
                var recorded = run.events().after(0).stream().filter(RunEvent.InterventionRecorded.class::isInstance)
                        .map(RunEvent.InterventionRecorded.class::cast).toList();
                assertEquals(List.of("cut"), recorded.stream().map(RunEvent.InterventionRecorded::checkpoint).toList());
            }
            // The same binding, run again, is a different run: the identity a product can be idempotent on never repeats.
            var again = new Script();
            assertInstanceOf(ScenarioOutcome.Passed.class, run(kestrel, target, intervening, again, FLUSH));
            assertNotEquals(binding.interventions.get(0).runId(), again.interventions.get(0).runId());
        });
    }

    @Test void anInterventionThatIsNotPerformedAsBoundIsNeverAPassAndTheOriginalObligationsStillApply() throws Exception {
        withKestrel((kestrel, backend, target) -> {
            var intervening = definition(Duration.ofSeconds(20), List.of("cut"));
            var silent = new Script();
            silent.nullReceipt = true;
            var noReceipt = run(kestrel, target, intervening, silent, FLUSH);
            assertInstanceOf(ScenarioOutcome.Invalid.class, noReceipt);
            assertTrue(noReceipt.toString().contains("not performed as bound"), noReceipt.toString());
            assertEquals(1, silent.interventions.size(), "an intervention is never retried");

            var other = new Script();
            other.receipt = new ActorBinding.Intervention("cut", ActorBinding.Mode.EXTERNAL, "restart-service");
            assertInstanceOf(ScenarioOutcome.Invalid.class, run(kestrel, target, intervening, other, FLUSH));

            var failing = new Script();
            failing.intervention = Behaviour.THROW;
            var failed = run(kestrel, target, intervening, failing, FLUSH);
            assertInstanceOf(ScenarioOutcome.InfrastructureError.class, failed);
            assertTrue(failed.toString().contains("flush-cache") && failed.toString().contains("cut"), failed.toString());
            assertEquals(1, failing.interventions.size());

            // The intervention changes nothing about the base obligation: a contradicted readback still fails after a correct intervention.
            var contradicting = new Script();
            contradicting.read = List.of(new ActorReadReport.ObservedRecord("plain", 0, 0, null, "other"));
            assertInstanceOf(ScenarioOutcome.Failed.class, run(kestrel, target, intervening, contradicting, FLUSH));
            for (var binding : List.of(silent, other, failing, contradicting)) assertEquals(1, binding.closed.get(), "every session is released");
        });
    }
}
