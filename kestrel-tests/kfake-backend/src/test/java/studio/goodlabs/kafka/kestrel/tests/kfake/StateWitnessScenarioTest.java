// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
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
import studio.goodlabs.kafka.kestrel.domain.assertion.Evidence;
import studio.goodlabs.kafka.kestrel.domain.assertion.EvidenceAssertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.FaultEffectivenessOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.KafkaWorkloadReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.KafkaWorkloadReport.DeliverySemantics;
import studio.goodlabs.kafka.kestrel.domain.assertion.KafkaWorkloadReport.InputRecord;
import studio.goodlabs.kafka.kestrel.domain.assertion.NoLossOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.NoUnjustifiedDuplicatesOracle;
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
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * State witnesses and the first oracles against the production backend (#62, #69): an unmodified Kafka producer
 * as the workload, the real sidecar, and the runner taking a witness while the session is open and judging it
 * after the trace is complete.
 *
 * <p>What the real backend cannot substantiate stays refused: kfake exposes no record contents, so the log
 * oracles are Unsupported before anything is provisioned rather than judged on a weaker read.
 */
class StateWitnessScenarioTest {

    private static final TopicPartition TP = new TopicPartition("contract-topic", 0);
    private static final ClusterSpecification SPEC =
            new ClusterSpecification(1, List.of(new TopicSpec("contract-topic", 1)), KafkaTarget.of(3, 7));
    private static final String LOG_END = "log-end";

    private static SidecarProcess sidecar;

    @BeforeAll
    static void start() {
        sidecar = new SidecarProcess(0);
    }

    @AfterAll
    static void stop() {
        sidecar.close();
    }

    /** Sends three records keyed r0, r1, r2, one at a time, with a producer that does not retry, and reports what it was told. */
    private static WorkloadDriver threeRecords() {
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
            List<InputRecord> inputs = new ArrayList<>();
            try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(config)) {
                for (int i = 0; i < 3; i++) {
                    String id = "r" + i;
                    boolean acknowledged;
                    try {
                        producer.send(new ProducerRecord<>("contract-topic", 0, id.getBytes(), "v".getBytes()))
                                .get(15, TimeUnit.SECONDS);
                        acknowledged = true;
                    } catch (ExecutionException e) {
                        acknowledged = false;
                    }
                    inputs.add(new InputRecord(id, TP, 1, acknowledged));
                }
            }
            return new KafkaWorkloadReport(inputs, DeliverySemantics.AT_LEAST_ONCE);
        };
    }

    private static Step inject(RequestPhase phase, RuleAction action) {
        return new Step.Inject(new FaultRule(
                new RuleId("fault"),
                RequestSelector.of(KnownKafkaIds.PRODUCE, "contract-topic", 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)),
                phase,
                action));
    }

    private static Step highWatermarkAtTheEnd() {
        return new Step.Witness(
                LOG_END,
                new StateRequest(new StateQuery.PartitionOffsets(java.util.Set.of(TP)), ConsistencyGuarantee.AT_LEAST_FRONTIER),
                Step.WitnessTiming.AFTER_WORKLOAD);
    }

    /** The log of the partition holds exactly {@code expected} records, as the backend's own state says. */
    private static Assertion theLogHolds(long expected, String name) {
        return new EvidenceAssertion() {
            @Override
            public String name() {
                return name;
            }

            @Override
            public List<WitnessRequirement> witnesses() {
                return List.of(new WitnessRequirement(LOG_END, "partition-offsets", ConsistencyGuarantee.AT_LEAST_FRONTIER));
            }

            @Override
            public AssertionResult evaluate(Evidence evidence) {
                var snapshot = evidence.witness(LOG_END);
                StateValue.PartitionOffset offsets = ((StateValue.PartitionOffsetsValue)
                                ((StateAnswer.Present) snapshot.answer()).value())
                        .offsets()
                        .get(TP);
                long records = offsets.highWatermark() - offsets.logStart();
                return records == expected && snapshot.frontier().isPresent()
                        ? AssertionResult.pass(name)
                        : AssertionResult.fail(name, "the log holds " + records + " records, frontier " + snapshot.frontier());
            }
        };
    }

    private ScenarioOutcome run(Scenario scenario) {
        GrpcClusterBackend backend = GrpcClusterBackend.connect(sidecar.channel());
        return new ScenarioExecutionService(backend, StepScenarioRunner.withWorkload(threeRecords())).execute(scenario);
    }

    @Test
    void aProduceRefusedBeforeItWasAppliedIsToldApartFromOneThatWasAppliedAndNeverAcknowledgedByTheLogItself() {
        // The client sees one failed record in both runs. Only the broker's own state says whether it is in the log.
        Scenario neverApplied = new Scenario(
                "never-applied",
                SPEC,
                java.util.Set.of(),
                List.of(inject(RequestPhase.BEFORE_APPLY, new RuleAction.ReturnError(new KafkaErrorCode((short) 10))), highWatermarkAtTheEnd(), new Step.StartWorkload(), new Step.AwaitWorkload()),
                List.of(new FaultEffectivenessOracle(List.of("fault")), theLogHolds(2, "the refused record is not in the log")),
                Duration.ofSeconds(60));
        Scenario appliedNotAcknowledged = new Scenario(
                "applied-not-acknowledged",
                SPEC,
                java.util.Set.of(),
                List.of(inject(RequestPhase.AFTER_APPLY_BEFORE_RESPONSE, new RuleAction.DisconnectConnection()), highWatermarkAtTheEnd(), new Step.StartWorkload(), new Step.AwaitWorkload()),
                List.of(new FaultEffectivenessOracle(List.of("fault")), theLogHolds(3, "the unacknowledged record is in the log")),
                Duration.ofSeconds(60));

        ScenarioOutcome refused = run(neverApplied);
        ScenarioOutcome lost = run(appliedNotAcknowledged);

        assertThat(refused).as("%s", refused).isInstanceOf(ScenarioOutcome.Passed.class);
        assertThat(lost).as("%s", lost).isInstanceOf(ScenarioOutcome.Passed.class);
    }

    @Test
    void theWitnessAssertionFailsTheRunWhenTheStateIsNotWhatTheScenarioClaims() {
        Scenario wrong = new Scenario(
                "wrong-claim",
                SPEC,
                java.util.Set.of(),
                List.of(inject(RequestPhase.BEFORE_APPLY, new RuleAction.ReturnError(new KafkaErrorCode((short) 10))), highWatermarkAtTheEnd(), new Step.StartWorkload(), new Step.AwaitWorkload()),
                List.of(theLogHolds(3, "all three records are in the log")),
                Duration.ofSeconds(60));

        assertThat(run(wrong)).isInstanceOfSatisfying(ScenarioOutcome.Failed.class, failed ->
                assertThat(failed.detail()).contains("the log holds 2 records"));
    }

    @Test
    void theLogOraclesAreUnsupportedOnABackendThatCannotReadTheLogAndNothingIsProvisioned() {
        Scenario scenario = new Scenario(
                "no-loss",
                SPEC,
                java.util.Set.of(),
                List.of(new Step.Witness(
                        "log",
                        StateRequest.unordered(new StateQuery.LogRead(TP, 100, ReadIsolation.READ_UNCOMMITTED)),
                        Step.WitnessTiming.AFTER_WORKLOAD), new Step.StartWorkload(), new Step.AwaitWorkload()),
                List.of(new NoLossOracle(List.of("log")), new NoUnjustifiedDuplicatesOracle(List.of("log"))),
                Duration.ofSeconds(60));

        ScenarioOutcome outcome = run(scenario);

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Unsupported.class, unsupported -> {
            assertThat(unsupported.missing()).extracting(Object::toString).containsExactly("state.read.log");
            assertThat(unsupported.stage()).hasToString("PREFLIGHT");
        });
    }
}
