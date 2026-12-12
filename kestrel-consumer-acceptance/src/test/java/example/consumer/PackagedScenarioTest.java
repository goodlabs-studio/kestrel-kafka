// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package example.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.opentest4j.TestAbortedException;
import studio.goodlabs.kafka.kestrel.adapters.junit5.KestrelTest;
import studio.goodlabs.kafka.kestrel.adapters.junit5.ScenarioFailedError;
import studio.goodlabs.kafka.kestrel.adapters.junit5.ScenarioNotVerifiedError;
import studio.goodlabs.kafka.kestrel.adapters.junit5.Scenarios;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.NativeAssertion;
import studio.goodlabs.kafka.kestrel.api.NativeDefinition;
import studio.goodlabs.kafka.kestrel.api.RunHandle;
import studio.goodlabs.kafka.kestrel.api.ScenarioBuilder;
import studio.goodlabs.kafka.kestrel.api.Workload;
import studio.goodlabs.kafka.kestrel.api.authoring.Faults;
import studio.goodlabs.kafka.kestrel.api.authoring.Selectors;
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
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.outcome.InapplicablePolicy;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.SuitePolicy;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;

/**
 * The first-alpha criterion of ADR-0008 (E), from a project that sees only the published artifacts: an
 * unmodified Apache Kafka client completes a deterministic scenario against the packaged backend, and the
 * result is reported through the JUnit adapter with the right outcome. There is no executable configured
 * and no Go on the PATH, so the sidecar is the packaged one, extracted into this run's own cache, verified
 * and launched by the registry the extension owns.
 *
 * <p>The failure paths matter as much as the pass: a client that does not recover fails the test, a scenario
 * the backend cannot honour does not pass, and skipping one is only ever an explicit abort.
 */
@Timeout(300)
@KestrelTest(backend = "kfake")
// The four tests run at the same time, on the one registry and the one sidecar process the extension shares: every
// scenario gets a cluster of its own, so none can see another's faults or traffic.
@Execution(ExecutionMode.CONCURRENT)
class PackagedScenarioTest {

    // --8<-- [start:workload]
    private static final ClusterSpecification SPEC =
            new ClusterSpecification(1, List.of(new TopicSpec("orders", 1)), KafkaTarget.of(3, 7));
    private static final int RECORDS = 3;

    /** What the application saw: how each record ended. */
    private record Acknowledgments(List<Optional<String>> failures) implements WorkloadObservations {}

    /** An ordinary producer that retries a retriable error on its own, as applications do. */
    private static Workload<Acknowledgments> producer(int retries) {
        return context -> {
            Properties config = new Properties();
            config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, context.endpoints().asBootstrapServers());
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
    // --8<-- [end:workload]

    // --8<-- [start:scenario-recovers]
    private static RequestSelector produce(int nth) {
        return Selectors.produce("orders", 0).nth(nth).build();
    }

    /** A retriable error on the first Produce, then a wait until the client has sent a Produce again. */
    private static NativeDefinition<Acknowledgments> recovers() {
        FaultRule notLeaderOnTheFirstProduce = Faults.failBeforeApply(
                new RuleId("not-leader-once"), produce(1), KnownKafkaIds.NOT_LEADER_OR_FOLLOWER);
        return ScenarioBuilder.named("produce-recovers-from-a-retriable-error")
                .cluster(SPEC)
                .steps(new Step.Inject(notLeaderOnTheFirstProduce),
                        new Step.PrepareObservation(new RuleId("kestrel-wait-1"), produce(2)),
                        new Step.StartWorkload(),
                        new Step.AwaitObservation(new RuleId("kestrel-wait-1")),
                        new Step.AwaitWorkload())
                .assertions(theFaultHitOnceAndTheClientSentAgain(), everyRecordWasAcknowledged())
                .deadline(Duration.ofSeconds(90))
                .buildNative(Acknowledgments.class);
    }
    // --8<-- [end:scenario-recovers]

    // --8<-- [start:scenario-unsupported]
    /** A fault the packaged backend does not provide (it refuses before-send faults), so it cannot be run. */
    private static NativeDefinition<Acknowledgments> needsAFaultTheBackendLacks() {
        FaultRule beforeSend = new FaultRule(
                new RuleId("lost-on-the-way-out"),
                produce(1),
                RequestPhase.BEFORE_SEND,
                new RuleAction.ReturnError(KnownKafkaIds.NOT_LEADER_OR_FOLLOWER));
        return ScenarioBuilder.named("needs-a-before-send-fault")
                .cluster(SPEC)
                .steps(new Step.Inject(beforeSend),
                        new Step.PrepareObservation(new RuleId("kestrel-wait-1"), produce(2)),
                        new Step.StartWorkload(),
                        new Step.AwaitObservation(new RuleId("kestrel-wait-1")),
                        new Step.AwaitWorkload())
                .assertions(everyRecordWasAcknowledged())
                .deadline(Duration.ofSeconds(30))
                .buildNative(Acknowledgments.class);
    }
    // --8<-- [end:scenario-unsupported]

    // --8<-- [start:assertion-protocol]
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
    // --8<-- [end:assertion-protocol]

    // --8<-- [start:assertion-application]
    private static NativeAssertion<Acknowledgments> everyRecordWasAcknowledged() {
        String name = "the application's records were all acknowledged despite the injected error";
        return new NativeAssertion<>(name, Acknowledgments.class, (trace, report) -> {
            List<Optional<String>> failures = report.failures();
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
        });
    }
    // --8<-- [end:assertion-application]

    /** The request a test makes of the facade: the native definition on the annotation's backend, bound to the client under test. */
    private static ExecutionRequest.Hosted<Acknowledgments> request(
            Scenarios scenarios, NativeDefinition<Acknowledgments> definition, Workload<Acknowledgments> client) {
        return ExecutionRequest.of(definition).on(scenarios.target()).workload(client);
    }

    // --8<-- [start:test-passes]
    @Test
    void anUnmodifiedClientCompletesTheScenarioAndTheAdapterReportsAPass(Scenarios scenarios) {
        RunHandle.Result<Acknowledgments> result = scenarios.run(request(scenarios, recovers(), producer(5)));

        assertThat(result.scenario().outcome()).isInstanceOfSatisfying(ScenarioOutcome.Passed.class, passed ->
                assertThat(passed.assertions()).hasSize(2).allMatch(AssertionResult::passed));
    }
    // --8<-- [end:test-passes]

    // --8<-- [start:test-fails]
    @Test
    void aClientThatDoesNotRecoverFailsTheTestWithTheRecordThatWasLost(Scenarios scenarios) {
        ScenarioFailedError failure =
                assertThrows(ScenarioFailedError.class, () -> scenarios.run(request(scenarios, recovers(), producer(0))));

        assertThat(failure.result().outcome()).isInstanceOf(ScenarioOutcome.Failed.class);
        assertThat(failure).hasMessageContaining("record 0 failed with");
    }
    // --8<-- [end:test-fails]

    // --8<-- [start:test-unsupported]
    @Test
    void aScenarioThePackagedBackendCannotHonourFailsTheTestAndNamesWhatIsMissing(Scenarios scenarios) {
        ScenarioNotVerifiedError failure = assertThrows(
                ScenarioNotVerifiedError.class, () -> scenarios.run(request(scenarios, needsAFaultTheBackendLacks(), producer(5))));

        assertThat(failure.result().outcome()).isInstanceOf(ScenarioOutcome.Unsupported.class);
        assertThat(failure).hasMessageContaining("unsupported at PREFLIGHT").hasMessageContaining("fault.before-send");
    }
    // --8<-- [end:test-unsupported]

    // --8<-- [start:test-skip]
    @Test
    @KestrelTest(
            backend = "kfake",
            unsupported = SuitePolicy.UNSUPPORTED_IS_SKIP,
            inapplicable = InapplicablePolicy.INAPPLICABLE_IS_SKIP)
    void skippingAnUnsupportedScenarioIsAnExplicitAbortNeverAPass(Scenarios scenarios) {
        TestAbortedException aborted = assertThrows(
                TestAbortedException.class, () -> scenarios.run(request(scenarios, needsAFaultTheBackendLacks(), producer(5))));

        assertThat(aborted).hasMessageContaining("aborted, not passed");
    }
    // --8<-- [end:test-skip]
}
