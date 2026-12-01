// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;
import org.junit.jupiter.api.DynamicTest;
import studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource;
import studio.goodlabs.kafka.kestrel.determinism.VirtualWaits;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
import studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolAssertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;

/**
 * One table over the outcome-aggregation matrix of the baseline (milestone-d-design-baseline.md, section 8; DEC-D16,
 * reconciliation M-D3): a situation, and the single conclusion it must reach. Each row runs the real service and the
 * real step engine against the scripted double; the rows the baseline lists for hosts are the remote suites' (C71 to
 * C73), the no-applicable-variant row is {@code VariantSelectionTest}'s. A row that is not a pass is never allowed to
 * become one, and the table has exactly one pass.
 */
// A watchdog only: on time that never moves by itself a broken wait would otherwise hang the build.
@org.junit.jupiter.api.Timeout(value = 120, unit = java.util.concurrent.TimeUnit.SECONDS)
class OutcomeAggregationTest {

    private static final KafkaErrorCode TOO_LARGE = new KafkaErrorCode((short) 10);
    private static final ClusterSpecification SPEC =
            new ClusterSpecification(1, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 7));

    private record Answers(int requests) implements WorkloadObservations {}

    /** How a situation is staged, run, and what it must conclude. */
    private record Row(String situation, Supplier<Staged> stage, Function<Staged, ScenarioOutcome> run, Check expected) {}

    private interface Check {
        void verify(ScenarioOutcome outcome, Staged staged);
    }

    private static final class Staged {
        final ScriptedCluster cluster;
        final Scenario scenario;
        final StepScenarioRunner runner;

        Staged(ScriptedCluster cluster, Scenario scenario, StepScenarioRunner runner) {
            this.cluster = cluster;
            this.scenario = scenario;
            this.runner = runner;
        }
    }

    private static volatile CountDownLatch assertionStarted = new CountDownLatch(1);

    // --- building blocks ---

    private static RequestSelector produce(int nth) {
        return RequestSelector.of(KnownKafkaIds.PRODUCE, "t", 0, new Occurrence(nth, OccurrenceScope.TOPIC_PARTITION));
    }

    private static FaultRule tooLargeOn(String id, int nth) {
        return new FaultRule(new RuleId(id), produce(nth), RequestPhase.BEFORE_APPLY, new RuleAction.ReturnError(TOO_LARGE));
    }

    private static Assertion protocol(String name, boolean passes) {
        return new ProtocolAssertion() {
            @Override
            public String name() {
                return name;
            }

            @Override
            public Set<CapabilityRequirement> requires() {
                return Set.of(
                        new CapabilityRequirement(CoreCapabilities.OBSERVATION),
                        new CapabilityRequirement(ObservationCapabilities.FAULT_APPLIED));
            }

            @Override
            public AssertionResult evaluate(List<ScenarioEvent> trace) {
                return passes ? AssertionResult.pass(name) : AssertionResult.fail(name, "the evidence disproves it");
            }
        };
    }

    /** An assertion that is still being evaluated when the run is cancelled, and whose answer is a failure. */
    private static Assertion failsWhileBeingCancelled() {
        return new ProtocolAssertion() {
            @Override
            public String name() {
                return "decisive";
            }

            @Override
            public Set<CapabilityRequirement> requires() {
                return Set.of(new CapabilityRequirement(CoreCapabilities.OBSERVATION));
            }

            @Override
            public AssertionResult evaluate(List<ScenarioEvent> trace) {
                assertionStarted.countDown();
                try {
                    new CountDownLatch(1).await(); // evaluating until the run interrupts it, which nothing else ends
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return AssertionResult.fail("decisive", "conclusively violated");
            }
        };
    }

    private static WorkloadDriver produces(ScriptedCluster cluster, int requests) {
        return endpoints -> {
            for (int i = 0; i < requests; i++) {
                cluster.only().request(KnownKafkaIds.PRODUCE, "t", 0);
            }
            return new Answers(requests);
        };
    }

    private static Scenario scenario(List<Step> steps, List<Assertion> assertions) {
        return new Scenario("matrix", SPEC, Set.of(), steps, assertions, Duration.ofSeconds(20));
    }

    private static Staged standard(List<Step> steps, List<Assertion> assertions, int requests) {
        ScriptedCluster cluster = new ScriptedCluster();
        return new Staged(cluster, scenario(steps, assertions), StepScenarioRunner.withWorkload(produces(cluster, requests)));
    }

    private static ScenarioOutcome execute(Staged staged) {
        return new ScenarioExecutionService(staged.cluster, staged.runner).execute(staged.scenario);
    }

    /** What a test waits for, by notification, before it interrupts the run: a state of the system and never a duration. */
    private interface Reached {
        void await() throws InterruptedException;
    }

    private static ScenarioOutcome interruptedAfter(Staged staged, Reached ready) {
        AtomicReference<ScenarioOutcome> outcome = new AtomicReference<>();
        Thread runner = new Thread(() -> outcome.set(execute(staged)));
        runner.start();
        try {
            ready.await();
            runner.interrupt();
            runner.join(30_000); // a watchdog on the join, which returns the moment the run ends
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
        return outcome.get();
    }

    private static Reached operation(Staged staged, String operation) {
        return () -> staged.cluster.awaitOperation(operation);
    }

    private static Reached assertionStarted() {
        return () -> assertThat(assertionStarted.await(30, java.util.concurrent.TimeUnit.SECONDS))
                .as("the assertion was never started").isTrue();
    }

    // --- the matrix ---

    private static List<Row> rows() {
        List<Row> rows = new ArrayList<>();

        rows.add(new Row(
                "valid, supported, every mandatory assertion proved, cleanup succeeded: Passed",
                () -> standard(List.of(new Step.Inject(tooLargeOn("r", 1)), new Step.PrepareObservation(new RuleId("kestrel-wait-1"), produce(2)), new Step.StartWorkload(), new Step.AwaitObservation(new RuleId("kestrel-wait-1")), new Step.AwaitWorkload()), List.of(protocol("holds", true)), 2),
                OutcomeAggregationTest::execute,
                (outcome, staged) -> assertThat(outcome).isInstanceOf(ScenarioOutcome.Passed.class)));

        rows.add(new Row(
                "an invalid definition on a backend that also lacks the capability: Invalid, decided before any backend is asked",
                () -> {
                    ScriptedCluster nothing = new ScriptedCluster(Set.of());
                    return new Staged(nothing, scenario(List.of(new Step.Inject(tooLargeOn("r", 1))), List.of()),
                            StepScenarioRunner.withoutWorkload());
                },
                OutcomeAggregationTest::execute,
                (outcome, staged) -> {
                    assertThat(outcome).isInstanceOf(ScenarioOutcome.Invalid.class);
                    assertThat(staged.cluster.sessions).as("nothing was provisioned").isEmpty();
                }));

        rows.add(new Row(
                "an unsupported operation at preflight: Unsupported, no side effects",
                () -> {
                    ScriptedCluster nothing = new ScriptedCluster(Set.of());
                    return new Staged(nothing, scenario(List.of(new Step.Inject(tooLargeOn("r", 1))), List.of(protocol("holds", true))),
                            StepScenarioRunner.withoutWorkload());
                },
                OutcomeAggregationTest::execute,
                (outcome, staged) -> {
                    assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Unsupported.class,
                            unsupported -> assertThat(unsupported.stage()).isEqualTo(UnsupportedStage.PREFLIGHT));
                    assertThat(staged.cluster.sessions).isEmpty();
                }));

        rows.add(new Row(
                "a conclusive invariant violation: Failed, the evidence is kept",
                () -> standard(List.of(new Step.Inject(tooLargeOn("r", 1)), new Step.PrepareObservation(new RuleId("kestrel-wait-1"), produce(2)), new Step.StartWorkload(), new Step.AwaitObservation(new RuleId("kestrel-wait-1")), new Step.AwaitWorkload()), List.of(protocol("holds", false)), 2),
                OutcomeAggregationTest::execute,
                (outcome, staged) -> assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Failed.class,
                        failed -> assertThat(failed.assertions()).hasSize(1))));

        rows.add(new Row(
                "a requested fault that never matched: Invalid (it was not exercised), never Passed",
                () -> standard(List.of(new Step.Inject(tooLargeOn("r", 99)), new Step.StartWorkload(), new Step.AwaitWorkload()), List.of(protocol("holds", true)), 2),
                OutcomeAggregationTest::execute,
                (outcome, staged) -> assertThat(outcome).isInstanceOf(ScenarioOutcome.Invalid.class)));

        rows.add(new Row(
                "required evidence lost before evaluation: InfrastructureError, never Passed",
                () -> {
                    Staged staged = standard(List.of(new Step.StartWorkload(), new Step.AwaitWorkload()), List.of(protocol("holds", true)), 3);
                    staged.cluster.loseAfter = 1;
                    return staged;
                },
                OutcomeAggregationTest::execute,
                (outcome, staged) -> assertThat(outcome).isInstanceOf(ScenarioOutcome.InfrastructureError.class)));

        // The drain waits 300 ms of this time for a completion that never comes: the run is released by advancing exactly that.
        ManualTimeSource drainTime = new ManualTimeSource();
        rows.add(new Row(
                "the backend never completes the trace: InfrastructureError",
                () -> {
                    ScriptedCluster cluster = new ScriptedCluster().onTime(drainTime);
                    cluster.neverComplete = true;
                    return new Staged(cluster, scenario(List.of(new Step.StartWorkload(), new Step.AwaitWorkload()), List.of(protocol("holds", true))),
                            new StepScenarioRunner(produces(cluster, 1), Duration.ofMillis(300)).withTimeSource(drainTime));
                },
                staged -> {
                    try {
                        return VirtualWaits.endingExactlyAt(drainTime, Duration.ofMillis(300), () -> execute(staged));
                    } catch (Exception e) {
                        throw new AssertionError(e);
                    }
                },
                (outcome, staged) -> assertThat(outcome).isInstanceOf(ScenarioOutcome.InfrastructureError.class)));

        rows.add(new Row(
                "cancellation before any proof: Cancelled, with nothing decided",
                () -> {
                    ScriptedCluster cluster = new ScriptedCluster();
                    return new Staged(cluster, scenario(List.of(new Step.PrepareObservation(new RuleId("kestrel-wait-1"), produce(99)), new Step.StartWorkload(), new Step.AwaitObservation(new RuleId("kestrel-wait-1")), new Step.AwaitWorkload()), List.of(protocol("holds", true))),
                            StepScenarioRunner.withWorkload(produces(cluster, 1)));
                },
                staged -> interruptedAfter(staged, operation(staged, "arm:kestrel-wait-1")),
                (outcome, staged) -> assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Cancelled.class,
                        cancelled -> assertThat(cancelled.assertions()).isEmpty())));

        rows.add(new Row(
                "a conclusive failure, then cancellation: Cancelled (never Passed), the failed assertion survives as a diagnostic",
                () -> {
                    assertionStarted = new CountDownLatch(1);
                    ScriptedCluster cluster = new ScriptedCluster();
                    return new Staged(cluster, scenario(List.of(new Step.StartWorkload(), new Step.AwaitWorkload()), List.of(failsWhileBeingCancelled())),
                            StepScenarioRunner.withWorkload(produces(cluster, 1)));
                },
                staged -> interruptedAfter(staged, assertionStarted()),
                (outcome, staged) -> assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Cancelled.class, cancelled -> {
                    assertThat(cancelled.assertions()).hasSize(1);
                    assertThat(cancelled.assertions().get(0).passed()).isFalse();
                })));

        rows.add(new Row(
                "every assertion held but the rules the run armed could not be taken away: InfrastructureError that keeps the asserted facts",
                () -> {
                    Staged staged = standard(List.of(new Step.Inject(tooLargeOn("r", 1)), new Step.StartWorkload(), new Step.AwaitWorkload()), List.of(protocol("holds", true)), 2);
                    staged.cluster.failDisarm = true;
                    return staged;
                },
                OutcomeAggregationTest::execute,
                (outcome, staged) -> assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.InfrastructureError.class, error -> {
                    assertThat(error.detail()).contains("could not be restored");
                    assertThat(error.assertions()).extracting(AssertionResult::passed).as("the facts stay").containsOnly(true);
                })));

        return rows;
    }

    @TestFactory
    List<DynamicTest> everyRowOfTheMatrixReachesItsConclusion() {
        List<DynamicTest> tests = new ArrayList<>();
        for (Row row : rows()) {
            tests.add(DynamicTest.dynamicTest(row.situation(), () -> {
                Staged staged = row.stage().get();
                ScenarioOutcome outcome = row.run().apply(staged);
                assertThat(outcome).as(row.situation()).isNotNull();
                row.expected().verify(outcome, staged);
            }));
        }
        return tests;
    }

    @Test
    void theOnlyPassInTheMatrixIsThePassRow() {
        long passes = 0;
        for (Row row : rows()) {
            if (row.run().apply(row.stage().get()) instanceof ScenarioOutcome.Passed) {
                passes++;
            }
        }
        assertThat(passes).as("every other situation is a non-pass").isEqualTo(1);
    }
}
