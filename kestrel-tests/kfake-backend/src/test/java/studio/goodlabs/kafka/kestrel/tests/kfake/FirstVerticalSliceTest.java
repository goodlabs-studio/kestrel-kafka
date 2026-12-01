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
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.GrpcClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver;
import studio.goodlabs.kafka.kestrel.application.service.ScenarioExecutionService;
import studio.goodlabs.kafka.kestrel.application.service.StepScenarioRunner;
import studio.goodlabs.kafka.kestrel.backends.inmemory.InMemoryBackend;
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
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.outcome.FailureReason;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;

/**
 * The first vertical slice (#38): an ordinary, unmodified Kafka producer that retries, a
 * deterministic fault on its first Produce, and a recovery invariant, executed by the real scenario
 * engine against the production kfake backend. The very same {@link Scenario} is then offered to the
 * in-memory double, which cannot honor it and must say so instead of passing.
 */
class FirstVerticalSliceTest {

    private static final ClusterSpecification SPEC =
            new ClusterSpecification(1, List.of(new TopicSpec("orders", 1)), KafkaTarget.of(3, 7));

    private static final int RECORDS = 3;

    private static SidecarProcess sidecar;

    @BeforeAll
    static void start() {
        sidecar = new SidecarProcess(0);
    }

    @AfterAll
    static void stop() {
        sidecar.close();
    }

    /** What the application saw: how each record ended, and whether it had to be sent again. */
    private record Acknowledgments(List<Optional<String>> failures) implements WorkloadObservations {}

    /** A producer that retries a retriable error on its own, as ordinary applications do. */
    private static WorkloadDriver retryingProducer(int retries) {
        return (BootstrapEndpoints endpoints) -> {
            Properties config = new Properties();
            config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, endpoints.asBootstrapServers());
            config.put(ProducerConfig.RETRIES_CONFIG, retries);
            config.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, 50);
            config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, false);
            config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000);
            config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 20_000);
            config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 10_000);
            config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
            config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
            List<Optional<String>> failures = new ArrayList<>();
            try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(config)) {
                for (int i = 0; i < RECORDS; i++) {
                    try {
                        producer.send(new ProducerRecord<>("orders", 0, null, ("order-" + i).getBytes()))
                                .get(30, TimeUnit.SECONDS);
                        failures.add(Optional.empty());
                    } catch (ExecutionException e) {
                        failures.add(Optional.of(e.getCause().getClass().getSimpleName()));
                    }
                }
            }
            return new Acknowledgments(failures);
        };
    }

    private static RequestSelector produce(int nth) {
        return RequestSelector.of(
                KnownKafkaIds.PRODUCE, "orders", 0, new Occurrence(nth, OccurrenceScope.TOPIC_PARTITION));
    }

    /** The error on the first Produce, then a wait until the client has sent a Produce again. */
    private static Scenario scenario() {
        FaultRule notLeaderOnTheFirstProduce = new FaultRule(
                new RuleId("not-leader-once"),
                produce(1),
                RequestPhase.BEFORE_APPLY,
                new RuleAction.ReturnError(KnownKafkaIds.NOT_LEADER_OR_FOLLOWER));
        return new Scenario(
                "produce-recovers-from-a-retriable-error",
                SPEC,
                Set.of(),
                List.of(new Step.Inject(notLeaderOnTheFirstProduce), new Step.PrepareObservation(new RuleId("kestrel-wait-1"), produce(2)), new Step.StartWorkload(),  new Step.AwaitObservation(new RuleId("kestrel-wait-1")), new Step.AwaitWorkload()),
                List.of(theFaultHitOnceAndTheClientSentAgain(), everyRecordWasAcknowledged()),
                Duration.ofSeconds(90));
    }

    /** On the wire: the fault was applied exactly once, because of its match, and a retry followed. */
    private static Assertion theFaultHitOnceAndTheClientSentAgain() {
        String name = "the fault was applied once, caused by its match, and the client sent the Produce again";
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
                        new CapabilityRequirement(ObservationCapabilities.RULE_MATCHED),
                        new CapabilityRequirement(ObservationCapabilities.REQUEST_OBSERVED));
            }

            @Override
            public AssertionResult evaluate(List<ScenarioEvent> trace) {
                List<ScenarioEvent.FaultApplied> applied = trace.stream()
                        .filter(ScenarioEvent.FaultApplied.class::isInstance)
                        .map(ScenarioEvent.FaultApplied.class::cast)
                        .filter(a -> a.ruleId().value().equals("not-leader-once"))
                        .toList();
                boolean caused = applied.stream().allMatch(a -> trace.stream()
                        .anyMatch(e -> e instanceof ScenarioEvent.RuleMatched m && a.causedBy().equals(Optional.of(m.eventId()))));
                long produces = trace.stream()
                        .filter(ScenarioEvent.RequestObserved.class::isInstance)
                        .map(ScenarioEvent.RequestObserved.class::cast)
                        .filter(r -> r.api().equals(KnownKafkaIds.PRODUCE))
                        .count();
                boolean held = applied.size() == 1 && caused && produces >= RECORDS + 1;
                return held
                        ? AssertionResult.pass(name)
                        : AssertionResult.fail(name, "applied " + applied.size() + " time(s), caused by a match: "
                                + caused + ", Produce requests seen: " + produces + " (expected at least " + (RECORDS + 1) + ")");
            }
        };
    }

    /** The recovery invariant, from the application's side: nothing was lost to the injected error. */
    private static Assertion everyRecordWasAcknowledged() {
        String name = "the application's records were all acknowledged despite the injected error";
        return new ApplicationAssertion() {
            @Override
            public String name() {
                return name;
            }

            @Override
            public AssertionResult evaluate(List<ScenarioEvent> trace, WorkloadObservations workload) {
                List<Optional<String>> failures = ((Acknowledgments) workload).failures();
                boolean held = failures.size() == RECORDS && failures.stream().allMatch(Optional::isEmpty);
                if (held) {
                    return AssertionResult.pass(name);
                }
                List<String> unsuccessful = new ArrayList<>();
                for (int i = 0; i < failures.size(); i++) {
                    int record = i;
                    failures.get(i).ifPresent(error -> unsuccessful.add("record " + record + " failed with " + error));
                }
                return AssertionResult.fail(name, unsuccessful.isEmpty()
                        ? "expected " + RECORDS + " outcomes, saw " + failures.size()
                        : String.join("; ", unsuccessful));
            }
        };
    }

    private static ScenarioOutcome execute(ClusterBackend backend, WorkloadDriver workload, Scenario scenario) {
        return new ScenarioExecutionService(backend, StepScenarioRunner.withWorkload(workload)).execute(scenario);
    }

    @Test
    void anOrdinaryRetryingClientRecoversFromTheInjectedErrorAndTheTraceProvesIt() {
        ScenarioOutcome outcome = execute(
                GrpcClusterBackend.connect(sidecar.channel()), retryingProducer(5), scenario());

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Passed.class, passed ->
                assertThat(passed.assertions()).hasSize(2).allMatch(AssertionResult::passed));
    }

    @Test
    void theSameScenarioFailsForAClientThatDoesNotRetry() {
        // The recovery invariant itself must fail, independently of the protocol assertion (which also
        // fails here, as there is no retry to count), so each is checked by name.
        ScenarioOutcome outcome = execute(
                GrpcClusterBackend.connect(sidecar.channel()), retryingProducer(0), scenario());

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Failed.class, failed -> {
            assertThat(failed.reason()).isEqualTo(FailureReason.ASSERTION_FAILED);
            AssertionResult application = failed.assertions().stream()
                    .filter(r -> r.assertion().startsWith("the application's records"))
                    .findFirst()
                    .orElseThrow();
            assertThat(application.passed()).isFalse();
            assertThat(application.detail()).contains("record 0 failed with").doesNotContain("record 1");
        });
    }

    @Test
    void theSameScenarioOnTheInMemoryDoubleIsUnsupportedNeverAPass() {
        ScenarioOutcome outcome = execute(new InMemoryBackend(), retryingProducer(5), scenario());

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Unsupported.class, unsupported -> {
            assertThat(unsupported.stage()).isEqualTo(UnsupportedStage.PREFLIGHT);
            assertThat(unsupported.missing()).as("the double advertises no faults and no observation").isNotEmpty();
        });
    }
}
