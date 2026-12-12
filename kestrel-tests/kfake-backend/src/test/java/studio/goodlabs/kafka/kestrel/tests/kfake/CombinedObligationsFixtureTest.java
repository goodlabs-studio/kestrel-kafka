// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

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
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.GrpcClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver;
import studio.goodlabs.kafka.kestrel.application.service.ScenarioExecutionService;
import studio.goodlabs.kafka.kestrel.application.service.StepScenarioRunner;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.assertion.Comparison;
import studio.goodlabs.kafka.kestrel.domain.assertion.CountOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ExactLogOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.FaultAppliedAssertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.KafkaWorkloadReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.KafkaWorkloadReport.DeliverySemantics;
import studio.goodlabs.kafka.kestrel.domain.assertion.KafkaWorkloadReport.InputRecord;
import studio.goodlabs.kafka.kestrel.domain.assertion.NeverObservedOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.NoUnjustifiedDuplicatesOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.RetryIdentityOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariant;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariantOracle;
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
import studio.goodlabs.kafka.kestrel.domain.identity.WitnessRef;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * The extensibility fixture "combine retry identity, record equality, cardinality and absence obligations" of the operation and evidence algebra,
 * executable (#525, S18, algebra fixture 4), against a real kfake sidecar and an unmodified Kafka producer. One experiment states, with the
 * public abstractions only and no experiment-specific type:
 *
 * <ul>
 *   <li>retry identity: the retry reused the producer identity of the lost send;
 *   <li>record equality: the log equals the expected record exactly, byte for byte;
 *   <li>cardinality: the partition ends at exactly one record, the broker saw exactly two Produce requests (the original and one retry) and
 *       exactly one InitProducerId;
 *   <li>absence: no second producer identity, no DUPLICATE_SEQUENCE_NUMBER and no unjustified duplicate.
 * </ul>
 *
 * The assertions are conjunctive: each must pass and none masks another. The negative control satisfies the same premises (the same applied
 * fault, an idempotent producer) and defeats only the recovery, by resending from a new producer, and each obligation that the resend breaks fails
 * by name while the ones it leaves intact still pass.
 */
class CombinedObligationsFixtureTest {

    private static final String TOPIC = "orders";
    private static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);
    private static final RuleId LOST = new RuleId("lose-the-first-acknowledgement");
    private static final String VALUE = "order-1";
    private static final String END = "end-offset";
    private static final String LOG = "log";

    private static SidecarProcess sidecar;

    @BeforeAll
    static void start() {
        sidecar = new SidecarProcess(0);
    }

    @AfterAll
    static void stop() {
        sidecar.close();
    }

    private static Properties producerConfig(BootstrapEndpoints endpoints, boolean expiresInsteadOfRetrying) {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, endpoints.asBootstrapServers());
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        if (expiresInsteadOfRetrying) {
            // a retry backoff longer than the delivery timeout: the batch expires instead of being retried
            config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 1_000);
            config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 1_000);
            config.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, 10_000);
            config.put(ProducerConfig.RETRY_BACKOFF_MAX_MS_CONFIG, 10_000);
        } else {
            config.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, 50);
            config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000);
            config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 20_000);
        }
        return config;
    }

    private static ProducerRecord<byte[], byte[]> order() {
        return new ProducerRecord<>(TOPIC, 0, VALUE.getBytes(StandardCharsets.UTF_8), VALUE.getBytes(StandardCharsets.UTF_8));
    }

    private static KafkaWorkloadReport reported(int sends) {
        return new KafkaWorkloadReport(List.of(new InputRecord(VALUE, PARTITION, sends, true)), DeliverySemantics.AT_LEAST_ONCE);
    }

    /** The idempotent producer the application uses: its retry after the lost acknowledgement reuses its identity. */
    private static WorkloadDriver recoveringApplication() {
        return endpoints -> {
            try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(producerConfig(endpoints, false))) {
                producer.send(order()).get(30, TimeUnit.SECONDS);
            } catch (ExecutionException | java.util.concurrent.TimeoutException | InterruptedException e) {
                throw new IllegalStateException(e);
            }
            return reported(1);
        };
    }

    /** Handles the failure wrongly: resends the record from a new producer, which has a new identity, so the first, applied, write is duplicated. */
    private static WorkloadDriver applicationThatResendsFromANewProducer() {
        return endpoints -> {
            try (KafkaProducer<byte[], byte[]> first = new KafkaProducer<>(producerConfig(endpoints, true))) {
                first.send(order()).get(30, TimeUnit.SECONDS);
                return reported(1);
            } catch (ExecutionException expired) {
                try (KafkaProducer<byte[], byte[]> second = new KafkaProducer<>(producerConfig(endpoints, false))) {
                    second.send(order()).get(30, TimeUnit.SECONDS);
                    return reported(2);
                } catch (ExecutionException | java.util.concurrent.TimeoutException | InterruptedException e) {
                    throw new IllegalStateException(e);
                }
            } catch (java.util.concurrent.TimeoutException | InterruptedException e) {
                throw new IllegalStateException(e);
            }
        };
    }

    private static final String RETRY = "idempotent retry identity for " + LOST.value();
    private static final String CARDINALITY_STATE = "exactly one record";
    private static final String CARDINALITY_REQUESTS = new CountOracle(KnownKafkaIds.PRODUCE, CountOracle.Target.REQUESTS, Comparison.EXACTLY, 2).name();
    private static final String ABSENCE_OF_A_SECOND_IDENTITY = new CountOracle(KnownKafkaIds.INIT_PRODUCER_ID, CountOracle.Target.REQUESTS, Comparison.EXACTLY, 1).name();

    private static Scenario fixture() {
        List<Assertion> obligations = List.of(
                new FaultAppliedAssertion(LOST, 1),
                new RetryIdentityOracle(LOST, PARTITION, END),                                                                     // retry identity
                new ExactLogOracle(WitnessRef.log(LOG), PARTITION, 0, 1,
                        List.of(new StateValue.LogRecord(0, VALUE.getBytes(StandardCharsets.UTF_8), VALUE.getBytes(StandardCharsets.UTF_8)))), // record equality
                new StateInvariantOracle(CARDINALITY_STATE, List.of(new StateInvariant.EndOffset(END, PARTITION, Comparison.EXACTLY, 1))), // cardinality: state
                new CountOracle(KnownKafkaIds.PRODUCE, CountOracle.Target.REQUESTS, Comparison.EXACTLY, 2),                          // cardinality: traffic
                new CountOracle(KnownKafkaIds.INIT_PRODUCER_ID, CountOracle.Target.REQUESTS, Comparison.EXACTLY, 1),                 // absence of a second identity
                new NeverObservedOracle(KnownKafkaIds.PRODUCE, Optional.of(KafkaErrorCode.of(46))),                                  // absence: no DUPLICATE_SEQUENCE_NUMBER
                new NoUnjustifiedDuplicatesOracle(List.of(LOG)));                                                                    // absence: no unjustified duplicate
        return new Scenario("authored.combined-obligations", new ClusterSpecification(1, List.of(new TopicSpec(TOPIC, 1)), KafkaTarget.of(3, 7)), Set.of(),
                List.of(new Step.Inject(new FaultRule(LOST,
                                RequestSelector.of(KnownKafkaIds.PRODUCE, TOPIC, 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)),
                                RequestPhase.AFTER_APPLY_BEFORE_RESPONSE, new RuleAction.DisconnectConnection())),
                        new Step.StartWorkload(), new Step.AwaitWorkload(),
                        new Step.Witness(END, new StateRequest(new StateQuery.PartitionOffsets(Set.of(PARTITION)), ConsistencyGuarantee.AT_LEAST_FRONTIER), Step.WitnessTiming.AFTER_WORKLOAD),
                        new Step.Witness(LOG, new StateRequest(new StateQuery.LogRead(PARTITION, 32, ReadIsolation.READ_UNCOMMITTED), ConsistencyGuarantee.UNORDERED), Step.WitnessTiming.AFTER_WORKLOAD)),
                obligations, Duration.ofSeconds(90));
    }

    private static ScenarioOutcome run(WorkloadDriver application) {
        return new ScenarioExecutionService(GrpcClusterBackend.connect(sidecar.channel()), StepScenarioRunner.withWorkload(application)).execute(fixture());
    }

    @Test
    void anApplicationThatRecoversByRetryingSatisfiesRetryIdentityRecordEqualityCardinalityAndAbsenceTogether() {
        var outcome = run(recoveringApplication());

        assertThat(outcome).as("%s", outcome).isInstanceOf(ScenarioOutcome.Passed.class);
        var judged = ((ScenarioOutcome.Passed) outcome).assertions();
        assertThat(judged).hasSize(8).allMatch(AssertionResult::passed);
        assertThat(judged).extracting(AssertionResult::assertion).contains(RETRY, "exact-log:" + LOG, CARDINALITY_STATE, CARDINALITY_REQUESTS, ABSENCE_OF_A_SECOND_IDENTITY);
    }

    /** Negative control: the same premises, and only the recovery is wrong. Every obligation the resend breaks is failed by name; none masks another. */
    @Test
    void anApplicationThatResendsFromANewProducerFailsEachObligationItBreaksByNameAndNoneMasksAnother() {
        var outcome = run(applicationThatResendsFromANewProducer());

        assertThat(outcome).as("%s", outcome).isInstanceOf(ScenarioOutcome.Failed.class);
        var assertions = ((ScenarioOutcome.Failed) outcome).assertions();
        assertThat(assertions).filteredOn(a -> !a.passed()).extracting(AssertionResult::assertion)
                .contains(RETRY, "exact-log:" + LOG, CARDINALITY_STATE, ABSENCE_OF_A_SECOND_IDENTITY);
        // the premises hold, and an obligation the resend does not break is still judged and passes
        assertThat(assertions).filteredOn(AssertionResult::passed).extracting(AssertionResult::assertion).contains("fault-applied:" + LOST.value() + "=1");
    }
}
