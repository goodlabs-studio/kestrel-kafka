// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.NetworkException;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.GrpcClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver;
import studio.goodlabs.kafka.kestrel.application.service.ScenarioExecutionService;
import studio.goodlabs.kafka.kestrel.application.service.StepScenarioRunner;
import studio.goodlabs.kafka.kestrel.domain.assertion.ApplicationAssertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolAssertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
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
import studio.goodlabs.kafka.kestrel.domain.outcome.FailureReason;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;

/**
 * The scenario runner against the production backend, through the control protocol: a fault, an
 * observation wait and assertions on the observed trace, with an unmodified Apache Kafka client as
 * the workload. The outcome is whatever the real sidecar recorded, read from a trace the backend
 * itself said was complete.
 */
class KfakeScenarioRunTest {

    /** MESSAGE_TOO_LARGE: not retriable, so an unmodified client surfaces it. */
    private static final KafkaErrorCode MESSAGE_TOO_LARGE = new KafkaErrorCode((short) 10);

    private static final ClusterSpecification SPEC =
            new ClusterSpecification(1, List.of(new TopicSpec("contract-topic", 1)), KafkaTarget.of(3, 7));

    private static SidecarProcess sidecar;

    @BeforeAll
    static void start() {
        sidecar = new SidecarProcess(0);
    }

    @AfterAll
    static void stop() {
        sidecar.close();
    }

    /** What an application that produces and counts what it was told saw, per record. */
    private record Produced(List<OptionalInt> errorCodes) implements WorkloadObservations {}

    /** Produces {@code records} records one at a time with an unmodified client that does not retry. */
    private static WorkloadDriver producing(int records) {
        return (BootstrapEndpoints endpoints) -> {
            Properties config = new Properties();
            config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, endpoints.asBootstrapServers());
            config.put(ProducerConfig.RETRIES_CONFIG, 0);
            config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, false);
            config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000);
            config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 6_000);
            config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 10_000);
            config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
            config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
            List<OptionalInt> told = new ArrayList<>();
            try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(config)) {
                for (int i = 0; i < records; i++) {
                    try {
                        producer.send(new ProducerRecord<>("contract-topic", 0, null, ("v" + i).getBytes()))
                                .get(15, TimeUnit.SECONDS);
                        told.add(OptionalInt.empty());
                    } catch (ExecutionException e) {
                        told.add(e.getCause() instanceof NetworkException
                                ? OptionalInt.of(Integer.MIN_VALUE)
                                : OptionalInt.of(Errors.forException(e.getCause()).code()));
                    }
                }
            }
            return new Produced(told);
        };
    }

    private static RequestSelector produce(int nth) {
        return RequestSelector.of(
                KnownKafkaIds.PRODUCE, "contract-topic", 0, new Occurrence(nth, OccurrenceScope.TOPIC_PARTITION));
    }

    private static Step injectTooLargeOnTheFirstProduce() {
        return new Step.Inject(new FaultRule(
                new RuleId("too-large"), produce(1), RequestPhase.BEFORE_APPLY, new RuleAction.ReturnError(MESSAGE_TOO_LARGE)));
    }

    private static Assertion theFaultWasAppliedOnceAndCausedByItsMatch(int times) {
        String name = "the fault was applied " + times + " time(s), each caused by its match";
        return new ProtocolAssertion() {
            @Override
            public String name() {
                return name;
            }

            @Override
            public Set<CapabilityRequirement> requires() {
                return Set.of(
                        new CapabilityRequirement(CoreCapabilities.OBSERVATION),
                        new CapabilityRequirement(ObservationCapabilities.FAULT_APPLIED),
                        new CapabilityRequirement(ObservationCapabilities.RULE_MATCHED));
            }

            @Override
            public AssertionResult evaluate(List<ScenarioEvent> trace) {
                List<ScenarioEvent.FaultApplied> applied = trace.stream()
                        .filter(ScenarioEvent.FaultApplied.class::isInstance)
                        .map(ScenarioEvent.FaultApplied.class::cast)
                        .filter(a -> a.ruleId().value().equals("too-large"))
                        .toList();
                boolean caused = applied.stream().allMatch(a -> trace.stream()
                        .anyMatch(e -> e instanceof ScenarioEvent.RuleMatched m && a.causedBy().equals(Optional.of(m.eventId()))));
                return applied.size() == times && caused
                        ? AssertionResult.pass(name)
                        : AssertionResult.fail(name, "applied " + applied.size() + " time(s); caused by a match: " + caused);
            }
        };
    }

    private static Assertion theClientWasToldOnlyOnTheFirstRecord() {
        String name = "the client saw MESSAGE_TOO_LARGE on the first record and success on the second";
        return new ApplicationAssertion() {
            @Override
            public String name() {
                return name;
            }

            @Override
            public AssertionResult evaluate(List<ScenarioEvent> trace, WorkloadObservations workload) {
                List<OptionalInt> told = ((Produced) workload).errorCodes();
                return told.equals(List.of(OptionalInt.of(MESSAGE_TOO_LARGE.value()), OptionalInt.empty()))
                        ? AssertionResult.pass(name)
                        : AssertionResult.fail(name, told.toString());
            }
        };
    }

    private ScenarioOutcome run(Scenario scenario, WorkloadDriver workload) {
        GrpcClusterBackend backend = GrpcClusterBackend.connect(sidecar.channel());
        return new ScenarioExecutionService(backend, StepScenarioRunner.withWorkload(workload)).execute(scenario);
    }

    @Test
    void aFaultAnObservationWaitAndAssertionsPassOnTheProductionBackendWithAnUnmodifiedClient() {
        Scenario scenario = new Scenario(
                "produce-too-large-then-recover",
                SPEC,
                Set.of(),
                List.of(injectTooLargeOnTheFirstProduce(), new Step.PrepareObservation(new RuleId("kestrel-wait-1"), produce(2)), new Step.StartWorkload(),  new Step.AwaitObservation(new RuleId("kestrel-wait-1")), new Step.AwaitWorkload()),
                List.of(theFaultWasAppliedOnceAndCausedByItsMatch(1), theClientWasToldOnlyOnTheFirstRecord()),
                Duration.ofSeconds(60));

        ScenarioOutcome outcome = run(scenario, producing(2));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Passed.class, passed ->
                assertThat(passed.assertions()).hasSize(2).allMatch(AssertionResult::passed));
    }

    @Test
    void anAssertionThatDoesNotHoldOnTheRealTraceIsAFailureWithItsResults() {
        Scenario scenario = new Scenario(
                "wrong-expectation",
                SPEC,
                Set.of(),
                List.of(injectTooLargeOnTheFirstProduce(), new Step.PrepareObservation(new RuleId("kestrel-wait-1"), produce(2)), new Step.StartWorkload(),  new Step.AwaitObservation(new RuleId("kestrel-wait-1")), new Step.AwaitWorkload()),
                List.of(theFaultWasAppliedOnceAndCausedByItsMatch(2)),
                Duration.ofSeconds(60));

        ScenarioOutcome outcome = run(scenario, producing(2));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Failed.class, failed -> {
            assertThat(failed.reason()).isEqualTo(FailureReason.ASSERTION_FAILED);
            assertThat(failed.assertions()).hasSize(1).noneMatch(AssertionResult::passed);
        });
    }

    @Test
    void aWaitForAnOccurrenceThatNeverComesIsADeadlineFailureOnTheProductionBackend() {
        Scenario scenario = new Scenario(
                "never-happens",
                SPEC,
                Set.of(),
                List.of(new Step.PrepareObservation(new RuleId("kestrel-wait-1"), produce(50)), new Step.StartWorkload(),  new Step.AwaitObservation(new RuleId("kestrel-wait-1")), new Step.AwaitWorkload()),
                List.of(theFaultWasAppliedOnceAndCausedByItsMatch(0)),
                Duration.ofSeconds(8));

        ScenarioOutcome outcome = run(scenario, producing(2));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Failed.class, failed ->
                assertThat(failed.reason()).isEqualTo(FailureReason.DEADLINE_EXCEEDED));
    }
}
