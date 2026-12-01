// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.GrpcClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityResolution;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.contract.ObservationProbe;
import studio.goodlabs.kafka.kestrel.contract.ObservationTraffic.ProduceResult;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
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

/**
 * What the kfake backend is for, end to end: an unmodified Apache Kafka client produces through a
 * session, a deterministic fault is applied to exactly one request, and the events that show it are
 * observed through the control protocol. Also the honest edges: what is not supported is reported
 * as unsupported, never silently ignored.
 */
class KfakeEndToEndTest {

    /** MESSAGE_TOO_LARGE: not retriable, so an unmodified client surfaces it. */
    private static final int MESSAGE_TOO_LARGE = 10;

    private static final ClusterSpecification SPEC =
            new ClusterSpecification(1, List.of(new TopicSpec("contract-topic", 1)), KafkaTarget.of(3, 7));

    private static SidecarProcess sidecar;

    private KafkaTraffic traffic;

    @BeforeAll
    static void start() {
        sidecar = new SidecarProcess(0);
    }

    @AfterAll
    static void stop() {
        sidecar.close();
    }

    @AfterEach
    void closeTraffic() {
        if (traffic != null) {
            traffic.close();
        }
    }

    private static FaultRule produceFault(String id, RequestPhase phase, RuleAction action) {
        return new FaultRule(
                new RuleId(id),
                RequestSelector.of(KnownKafkaIds.PRODUCE, "contract-topic", 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)),
                phase,
                action);
    }

    @Test
    void anUnmodifiedKafkaClientProducesAndADeterministicFaultIsAppliedOnceAndObserved() {
        GrpcClusterBackend backend = GrpcClusterBackend.connect(sidecar.channel());
        traffic = new KafkaTraffic(sidecar);
        try (ClusterSession session = backend.start(SPEC)) {
            FaultRule rule = produceFault("too-large", RequestPhase.BEFORE_APPLY,
                    new RuleAction.ReturnError(new KafkaErrorCode((short) MESSAGE_TOO_LARGE)));
            ArmedRule armed = session.faults().arm(rule);
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.from(armed.replayCursor().getAsLong()));

            ProduceResult first = traffic.produce(session);
            ProduceResult second = traffic.produce(session);

            assertThat(first.errorCode()).as("the fault: what the unmodified client was told").hasValue(MESSAGE_TOO_LARGE);
            assertThat(second.acknowledged()).as("it fired once; the next request is applied").isTrue();
            ScenarioEvent.FaultApplied applied = probe.awaitFirst(ScenarioEvent.FaultApplied.class, java.time.Duration.ofSeconds(10))
                    .orElseThrow(() -> new AssertionError("the fault was applied but not observed"));
            assertThat(applied.ruleId()).isEqualTo(rule.id());
            assertThat(applied.phase()).isEqualTo(RequestPhase.BEFORE_APPLY);
            List<ScenarioEvent> events = probe.events();
            assertThat(events.get(0)).as("the stream from the arm cursor starts with the arming").isInstanceOf(ScenarioEvent.RuleArmed.class);
            ScenarioEvent.RuleMatched matched = probe.first(ScenarioEvent.RuleMatched.class).orElseThrow();
            assertThat(applied.causedBy()).as("a fault is caused by its match").contains(matched.eventId());
        }
    }

    /**
     * Given an error fault on a Produce and a producer that expects no acknowledgment (acks=0), when it sends, then
     * the fault cannot be executed (an error cannot be delivered to a request nobody answers, ADR-0015 section 8):
     * the run fails explicitly, and nothing is recorded as the fault applied, least of all a disconnect nobody
     * asked for (#56).
     */
    @Test
    void anErrorFaultOnAProduceNobodyAcknowledgesFailsTheRunAndIsNeverReportedAsApplied() throws Exception {
        GrpcClusterBackend backend = GrpcClusterBackend.connect(sidecar.channel());
        try (ClusterSession session = backend.start(SPEC)) {
            FaultRule rule = produceFault("no-answer", RequestPhase.BEFORE_APPLY,
                    new RuleAction.ReturnError(new KafkaErrorCode((short) MESSAGE_TOO_LARGE)));
            ArmedRule armed = session.faults().arm(rule);
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.from(armed.replayCursor().getAsLong()));

            java.util.Properties config = new java.util.Properties();
            config.put(org.apache.kafka.clients.CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, KafkaTraffic.bootstrap(session));
            config.put(org.apache.kafka.clients.producer.ProducerConfig.ACKS_CONFIG, "0");
            config.put(org.apache.kafka.clients.producer.ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, false);
            config.put(org.apache.kafka.clients.producer.ProducerConfig.MAX_BLOCK_MS_CONFIG, 10_000);
            config.put(org.apache.kafka.clients.producer.ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                    org.apache.kafka.common.serialization.ByteArraySerializer.class.getName());
            config.put(org.apache.kafka.clients.producer.ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                    org.apache.kafka.common.serialization.ByteArraySerializer.class.getName());
            try (org.apache.kafka.clients.producer.KafkaProducer<byte[], byte[]> producer =
                    new org.apache.kafka.clients.producer.KafkaProducer<>(config)) {
                producer.send(new org.apache.kafka.clients.producer.ProducerRecord<>(
                        "contract-topic", 0, "k".getBytes(), "v".getBytes()));
                producer.flush();
            }

            assertThat(probe.awaitEnd(java.time.Duration.ofSeconds(10)))
                    .as("the trace of a run whose fault could not be executed ends, and ends in a failure").isTrue();
            assertThat(probe.error()).as("the failure is explicit, never a clean end").isPresent();
            assertThat(probe.events())
                    .as("no FaultApplied claims an action: the requested fault was not executed and none was substituted")
                    .noneMatch(e -> e instanceof ScenarioEvent.FaultApplied);
        }
    }

    @Test
    void theBackendNegotiatesAndReportsWhatItIs() {
        GrpcClusterBackend backend = GrpcClusterBackend.connect(sidecar.channel());

        assertThat(backend.protocolVersion()).isEqualTo(2);
        assertThat(backend.backendName()).isEqualTo("kestrel-kfake");
    }

    @Test
    void whatTheSessionPresentsIsWhatWasPromisedBeforeProvisioning() {
        GrpcClusterBackend backend = GrpcClusterBackend.connect(sidecar.channel());

        CompatibilityResolution resolution = backend.resolveCompatibility(SPEC, Set.of());
        assertThat(resolution).isInstanceOf(CompatibilityResolution.Presents.class);
        try (ClusterSession session = backend.start(SPEC)) {
            assertThat(session.effectiveCompatibility())
                    .as("the effective profile is read from the running brokers and equals the promise")
                    .contains(((CompatibilityResolution.Presents) resolution).promised());
        }
    }

    @Test
    void aKafkaReleaseTheBackendCannotPresentIsUnsupportedNeverPromised() {
        GrpcClusterBackend backend = GrpcClusterBackend.connect(sidecar.channel());
        ClusterSpecification ancient = new ClusterSpecification(1, SPEC.topics(), KafkaTarget.of(0, 8));

        assertThat(backend.resolveCompatibility(ancient, Set.of())).isInstanceOf(CompatibilityResolution.Unsupported.class);
        assertThat(backend.preflight(ancient, Set.of())).isInstanceOf(PreflightResult.Unsupported.class);
        assertThatThrownBy(() -> backend.start(ancient)).isInstanceOf(BackendError.class);
    }

    @Test
    void whatTheBackendDoesNotDoIsReportedAsUnsupportedAndNeverIgnored() {
        GrpcClusterBackend backend = GrpcClusterBackend.connect(sidecar.channel());

        // The bounded log witness is now supported; a guarantee with no contract yet still is not.
        assertThat(backend.preflight(SPEC, Set.of(new CapabilityRequirement(studio.goodlabs.kafka.kestrel.contract.StateWitnessContract.LOG))))
                .isInstanceOf(PreflightResult.Supported.class);
        CapabilityId atomicAtFrontier = new CapabilityId("state.guarantee.atomic-at-frontier");
        assertThat(backend.preflight(SPEC, Set.of(new CapabilityRequirement(atomicAtFrontier))))
                .isInstanceOfSatisfying(PreflightResult.Unsupported.class, unsupported ->
                        assertThat(unsupported.missing()).containsExactly(atomicAtFrontier));
        try (ClusterSession session = backend.start(SPEC)) {
            FaultRule afterApply = produceFault("after", RequestPhase.AFTER_APPLY_BEFORE_RESPONSE,
                    new RuleAction.ReturnError(new KafkaErrorCode((short) 3)));
            assertThatThrownBy(() -> session.faults().arm(afterApply))
                    .isInstanceOfSatisfying(BackendError.CapabilityMissing.class, e ->
                            assertThat(e.missing()).containsExactly(
                                    new CapabilityId("fault.after-apply-before-response.error.api-0.code-3")));
            FaultRule unknownCode = produceFault("odd", RequestPhase.BEFORE_APPLY,
                    new RuleAction.ReturnError(new KafkaErrorCode((short) 1234)));
            assertThatThrownBy(() -> session.faults().arm(unknownCode)).isInstanceOf(BackendError.CapabilityMissing.class);
        }
    }

    @Test
    void sessionsOfOneSidecarAreIsolatedFromEachOther() {
        GrpcClusterBackend backend = GrpcClusterBackend.connect(sidecar.channel());
        traffic = new KafkaTraffic(sidecar);
        try (ClusterSession faulted = backend.start(SPEC); ClusterSession clean = backend.start(SPEC)) {
            faulted.faults().arm(produceFault("only-here", RequestPhase.BEFORE_APPLY,
                    new RuleAction.ReturnError(new KafkaErrorCode((short) MESSAGE_TOO_LARGE))));

            assertThat(traffic.produce(clean).acknowledged()).as("a rule armed in one session never touches another").isTrue();
            assertThat(traffic.produce(faulted).errorCode()).hasValue(MESSAGE_TOO_LARGE);
        }
    }
}
