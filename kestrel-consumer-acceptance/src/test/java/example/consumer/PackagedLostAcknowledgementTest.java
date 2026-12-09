// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package example.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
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
import studio.goodlabs.kafka.kestrel.adapters.junit5.Kestrel;
import studio.goodlabs.kafka.kestrel.adapters.junit5.ScenarioFailedError;
import studio.goodlabs.kafka.kestrel.adapters.junit5.Scenarios;
import studio.goodlabs.kafka.kestrel.api.ScenarioBuilder;
import studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver;
import studio.goodlabs.kafka.kestrel.domain.assertion.ApplicationAssertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.assertion.Comparison;
import studio.goodlabs.kafka.kestrel.domain.assertion.ExactLogOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.FaultAppliedAssertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.RetryIdentityOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariant;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariantOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioResult;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * The flagship experiment, from a project that sees only the published artifacts: a Produce is applied, its
 * response is lost, and an idempotent producer must recover without storing the record twice.
 *
 * <p>The verdict does not rest on the client having recovered. KESTREL separately requires that the fault was applied
 * to the selected Produce, that the producer retried the same batch identity, and that the partition log, read
 * through a witness the fault cannot see, holds the record exactly once. The negative control satisfies the same
 * premises (an idempotent producer, the same applied fault) and defeats only the recovery: the application resends
 * the record from a new producer, so the oracle must fail it.
 */
@Timeout(300)
@Kestrel(backend = "kfake")
class PackagedLostAcknowledgementTest {

    // --8<-- [start:lost-ack-scenario]
    private static final String TOPIC = "orders";
    private static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);
    private static final String VALUE = "order-1";
    private static final RuleId LOST_ACK = new RuleId("lose-the-first-acknowledgement");

    /**
     * The first Produce to the partition is applied, then its connection is closed before the response is written. The
     * workload runs to completion, then the end offset and the log are read by KESTREL, independently of the client.
     */
    private static Scenario lostAcknowledgement() {
        FaultRule loseTheAcknowledgement = new FaultRule(
                LOST_ACK,
                RequestSelector.of(
                        KnownKafkaIds.PRODUCE, TOPIC, 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)),
                RequestPhase.AFTER_APPLY_BEFORE_RESPONSE,
                new RuleAction.DisconnectConnection());
        byte[] stored = VALUE.getBytes(StandardCharsets.UTF_8);
        return ScenarioBuilder.named("produce-recovers-from-a-lost-acknowledgement")
                .cluster(new ClusterSpecification(1, List.of(new TopicSpec(TOPIC, 1)), KafkaTarget.of(3, 7)))
                .steps(new Step.Inject(loseTheAcknowledgement),
                        new Step.StartWorkload(),
                        new Step.AwaitWorkload(),
                        new Step.Witness(
                                "end-offset",
                                new StateRequest(
                                        new StateQuery.PartitionOffsets(Set.of(PARTITION)),
                                        ConsistencyGuarantee.AT_LEAST_FRONTIER),
                                Step.WitnessTiming.AFTER_WORKLOAD),
                        new Step.Witness(
                                "log",
                                new StateRequest(
                                        new StateQuery.LogRead(PARTITION, 32, ReadIsolation.READ_UNCOMMITTED),
                                        ConsistencyGuarantee.UNORDERED),
                                Step.WitnessTiming.AFTER_WORKLOAD))
                .assertions(
                        new FaultAppliedAssertion(LOST_ACK, 1),
                        new RetryIdentityOracle(LOST_ACK, PARTITION, "end-offset"),
                        new StateInvariantOracle(
                                "the partition holds one record",
                                List.of(new StateInvariant.EndOffset("end-offset", PARTITION, Comparison.EXACTLY, 1))),
                        new ExactLogOracle("log", PARTITION, 0, 1, List.of(new StateValue.LogRecord(0, null, stored))),
                        theProducerReportedSuccess())
                .deadline(Duration.ofSeconds(90))
                .build();
    }
    // --8<-- [end:lost-ack-scenario]

    // --8<-- [start:lost-ack-workload]
    /** What the application saw: the offset it was told, or the failure it had to handle. */
    private record Outcome(Optional<Long> acknowledgedOffset, Optional<String> failure) implements WorkloadObservations {}

    private static Properties idempotentProducerConfig(BootstrapEndpoints endpoints) {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, endpoints.asBootstrapServers());
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, 50);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        return config;
    }

    /** An ordinary idempotent producer. It sees only a closed connection, and relies on its own retry. */
    private static WorkloadDriver idempotentProducer() {
        return (BootstrapEndpoints endpoints) -> {
            Properties config = idempotentProducerConfig(endpoints);
            config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000);
            config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 30_000);
            try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(config)) {
                long offset = producer
                        .send(new ProducerRecord<>(TOPIC, 0, null, VALUE.getBytes(StandardCharsets.UTF_8)))
                        .get(30, TimeUnit.SECONDS)
                        .offset();
                return new Outcome(Optional.of(offset), Optional.empty());
            } catch (ExecutionException e) {
                return new Outcome(Optional.empty(), Optional.of(e.getCause().getClass().getSimpleName()));
            }
        };
    }
    // --8<-- [end:lost-ack-workload]

    // --8<-- [start:lost-ack-defective-workload]
    /**
     * The same idempotent producer, with a retry backoff longer than its delivery timeout: the batch expires instead
     * of being retried, so the application sees a failure it must handle. It handles it wrongly, by resending the record
     * from a new producer, which has a new identity. The first write was applied, so the record is stored twice.
     */
    private static WorkloadDriver applicationThatResendsFromANewProducer() {
        return (BootstrapEndpoints endpoints) -> {
            Properties config = idempotentProducerConfig(endpoints);
            config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 1_000);
            config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 1_000);
            config.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, 10_000);
            config.put(ProducerConfig.RETRY_BACKOFF_MAX_MS_CONFIG, 10_000);
            ProducerRecord<byte[], byte[]> record =
                    new ProducerRecord<>(TOPIC, 0, null, VALUE.getBytes(StandardCharsets.UTF_8));
            try (KafkaProducer<byte[], byte[]> first = new KafkaProducer<>(config)) {
                return new Outcome(Optional.of(first.send(record).get(30, TimeUnit.SECONDS).offset()), Optional.empty());
            } catch (ExecutionException expired) {
                Properties fresh = idempotentProducerConfig(endpoints);
                try (KafkaProducer<byte[], byte[]> second = new KafkaProducer<>(fresh)) {
                    long offset = second.send(record).get(30, TimeUnit.SECONDS).offset();
                    return new Outcome(Optional.of(offset), Optional.empty());
                } catch (ExecutionException | java.util.concurrent.TimeoutException | InterruptedException e) {
                    return new Outcome(Optional.empty(), Optional.of(e.getClass().getSimpleName()));
                }
            } catch (java.util.concurrent.TimeoutException | InterruptedException e) {
                return new Outcome(Optional.empty(), Optional.of(e.getClass().getSimpleName()));
            }
        };
    }
    // --8<-- [end:lost-ack-defective-workload]

    /** A client claim, kept apart from the evidence: the producer was told its send succeeded. */
    private static ApplicationAssertion theProducerReportedSuccess() {
        String name = "the producer reported that its send succeeded";
        return new ApplicationAssertion() {
            @Override
            public String name() {
                return name;
            }

            @Override
            public AssertionResult evaluate(
                    List<studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent> trace, WorkloadObservations workload) {
                Outcome outcome = (Outcome) workload;
                return outcome.acknowledgedOffset().isPresent()
                        ? AssertionResult.pass(name)
                        : AssertionResult.fail(name, "the send failed with " + outcome.failure().orElse("no outcome"));
            }
        };
    }

    // --8<-- [start:lost-ack-passes]
    @Test
    void anIdempotentProducerRecoversFromALostAcknowledgementWithoutDuplicatingTheRecord(Scenarios scenarios) {
        ScenarioResult result = scenarios.run(lostAcknowledgement(), idempotentProducer());

        assertThat(result.outcome()).isInstanceOfSatisfying(ScenarioOutcome.Passed.class, passed ->
                assertThat(passed.assertions()).hasSize(5).allMatch(AssertionResult::passed));
    }
    // --8<-- [end:lost-ack-passes]

    // --8<-- [start:lost-ack-fails]
    @Test
    void anApplicationThatResendsFromANewProducerStoresTheRecordTwiceAndFails(Scenarios scenarios) {
        ScenarioFailedError failure = assertThrows(
                ScenarioFailedError.class,
                () -> scenarios.run(lostAcknowledgement(), applicationThatResendsFromANewProducer()));

        ScenarioOutcome.Failed failed = (ScenarioOutcome.Failed) failure.result().outcome();
        // The client was told its resend succeeded, and the independent evidence says otherwise.
        assertThat(failed.assertions())
                .filteredOn(assertion -> !assertion.passed())
                .extracting(AssertionResult::assertion)
                .contains("the partition holds one record", "exact-log:log");
        assertThat(failed.assertions())
                .filteredOn(AssertionResult::passed)
                .extracting(AssertionResult::assertion)
                .contains("the producer reported that its send succeeded");
    }
    // --8<-- [end:lost-ack-fails]
}
