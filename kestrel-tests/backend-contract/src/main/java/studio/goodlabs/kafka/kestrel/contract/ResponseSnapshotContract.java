package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultCapabilities;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;

/**
 * Required of a backend that advertises {@code fault.before-send.patch.api-N.capture-response} and {@code ...replay-response}
 * (ADR-0015 amendment, "response capture and replay"). A capture keeps the genuine answer of one request and delivers it unchanged;
 * a replay answers a later request with that snapshot instead of its own answer. Proven on a Fetch, whose answer says how far the
 * log has grown, so a stale answer cannot be mistaken for a current one:
 *
 * <ul>
 *   <li>a capture is explicit and delivers the genuine answer: what the client reads is what it would have read, and only the
 *       request a rule selected is captured (a later answer nobody selected never replaces the snapshot);
 *   <li>a replay is stale and the cluster moved on: the log grew after the capture, the replayed answer still reports the old end,
 *       and the next answer reports the real one, so a replay changes what a client is told and nothing else;
 *   <li>both are recorded as the rule's fault at {@code BEFORE_SEND} and the response of that request is attributed to it.
 * </ul>
 */
public interface ResponseSnapshotContract extends ObservationFixture {

    String TOPIC = ResponsePatchContract.TOPIC;
    String SNAPSHOT = "contract-snapshot";
    CapabilityId CAPTURE = new CapabilityId("fault.before-send.patch.api-1.capture-response");
    CapabilityId REPLAY = new CapabilityId("fault.before-send.patch.api-1.replay-response");

    CapabilityId CAPTURE_METADATA = new CapabilityId("fault.before-send.patch.api-3.capture-response");
    CapabilityId REPLAY_METADATA = new CapabilityId("fault.before-send.patch.api-3.replay-response");

    /** Whether {@code capability} is a capture or a replay cell. */
    static boolean isSnapshotId(CapabilityId capability) {
        return capability.value().matches("fault\\.before-send\\.patch\\.api-\\d+\\.(capture|replay)-response");
    }

    /** The same hand-written traffic as the patch contract: a Produce that grows the log, and a Fetch that reports its end. */
    default Optional<ResponsePatchContract.PatchTraffic> snapshotTraffic() {
        return Optional.empty();
    }

    private ResponsePatchContract.PatchTraffic requireSnapshotTraffic() {
        return snapshotTraffic().orElseThrow(() -> new AssertionError(
                "the backend advertises response capture and replay but its test class supplies no PatchTraffic to prove it"));
    }

    private FaultRule rule(String id, ResponsePatch patch) {
        return new FaultRule(new RuleId(id),
                RequestSelector.of(new KafkaApiKey((short) 1), TOPIC, 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)),
                RequestPhase.BEFORE_SEND, new RuleAction.PatchResponse(List.of(patch)));
    }

    @Test
    default void aCaptureDeliversTheGenuineAnswerAndAReplayIsStaleWhileTheClusterMovesOn() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(CAPTURE), CAPTURE + " is not advertised");
        assertThat(createBackend().capabilities().supports(REPLAY))
                .as("a capture is advertised only with the replay that gives it meaning").isTrue();
        requireObservation();
        requireArming();
        ResponsePatchContract.PatchTraffic traffic = requireSnapshotTraffic();
        ClusterSpecification spec = new ClusterSpecification(1, List.of(new TopicSpec(TOPIC, 1)), KafkaTarget.of(3, 7));
        try (ClusterSession session = createBackend().start(spec)) {
            traffic.produceThrottleMillis(session); // one record: the log has an end to be stale about
            long[] before = traffic.fetchOffsets(session);
            assertThat(before[0]).as("the log has grown: its end is not the beginning").isPositive();

            FaultRule capture = rule("capture", new ResponsePatch.CaptureResponse(SNAPSHOT));
            assertThat(FaultCapabilities.required(capture)).contains(CAPTURE);
            ArmedRule armedCapture = session.faults().arm(capture);
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.from(armedCapture.replayCursor().getAsLong()));
            assertThat(traffic.fetchOffsets(session)).as("a capture delivers the genuine answer unchanged").isEqualTo(before);

            traffic.produceThrottleMillis(session);
            long[] now = traffic.fetchOffsets(session);
            assertThat(now[0]).as("the log grew after the capture, and an answer nobody selected is current").isGreaterThan(before[0]);

            FaultRule replay = rule("replay", new ResponsePatch.ReplayResponse(SNAPSHOT));
            assertThat(FaultCapabilities.required(replay)).contains(REPLAY);
            session.faults().arm(replay);
            assertThat(traffic.fetchOffsets(session))
                    .as("the replayed answer is the one captured: stale, though the log has moved on").isEqualTo(before);
            assertThat(traffic.fetchOffsets(session))
                    .as("the replay fired once and changed nothing of the cluster: the next answer is the real one").isEqualTo(now);
            traffic.produceThrottleMillis(session);
            assertThat(traffic.fetchOffsets(session)[0])
                    .as("the cluster is still live after a replay: the log keeps growing").isGreaterThan(now[0]);

            for (String id : List.of("capture", "replay")) {
                ScenarioEvent.FaultApplied applied = probe.awaitFirst(ScenarioEvent.FaultApplied.class,
                                f -> f.ruleId().value().equals(id), observationTimeout())
                        .orElseThrow(() -> new AssertionError(id + ": no FaultApplied was recorded"));
                assertThat(applied.phase()).as("%s is recorded at before-send", id).isEqualTo(RequestPhase.BEFORE_SEND);
                long boundary = traffic.lastRecordedSequence(session);
                assertThat(probe.awaitSequence(boundary, observationTimeout()))
                        .as("%s: the trace is delivered; subscription error %s", id, probe.error()).isTrue();
                assertThat(probe.events().stream()
                                .filter(e -> e instanceof ScenarioEvent.ResponseWritten w
                                        && w.requestId().equals(applied.requestId())
                                        && w.causedBy().equals(Optional.of(applied.eventId())))
                                .count())
                        .as("%s: the response recorded for that request is attributed to the fault", id)
                        .isEqualTo(1);
            }
            ObservationAsserts.assertOrderAndCausality(probe.events());
        }
    }

    /**
     * The same, for a Metadata answer: a leader move that follows the capture makes the replayed answer stale (it still names the old
     * leader) while the cluster, and the next answer, name the new one.
     */
    @Test
    default void aMetadataAnswerIsCapturedAndReplayedStaleAfterTheLeaderMoves() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(CAPTURE_METADATA), CAPTURE_METADATA + " is not advertised");
        assertThat(createBackend().capabilities().supports(REPLAY_METADATA))
                .as("a capture is advertised only with the replay that gives it meaning").isTrue();
        requireObservation();
        requireArming();
        ResponsePatchContract.PatchTraffic traffic = requireSnapshotTraffic();
        ClusterSpecification spec = new ClusterSpecification(2, List.of(new TopicSpec(TOPIC, 1)), KafkaTarget.of(3, 7));
        try (ClusterSession session = createBackend().start(spec)) {
            ResponsePatchContract.MetadataAnswer before = traffic.metadata(session, 0);
            assertThat(before.leader()).isNotNegative();

            RequestSelector selector = new RequestSelector(new KafkaApiKey((short) 3), java.util.Optional.empty(),
                    java.util.Optional.empty(), java.util.Optional.empty(), new Occurrence(1, OccurrenceScope.CLUSTER));
            FaultRule capture = new FaultRule(new RuleId("capture-metadata"), selector, RequestPhase.BEFORE_SEND,
                    new RuleAction.PatchResponse(List.of(new ResponsePatch.CaptureResponse(SNAPSHOT))));
            assertThat(FaultCapabilities.required(capture)).contains(CAPTURE_METADATA);
            ArmedRule armed = session.faults().arm(capture);
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.from(armed.replayCursor().getAsLong()));
            assertThat(traffic.metadata(session, 0)).as("a capture delivers the genuine answer unchanged").isEqualTo(before);

            int target = before.leader() == 0 ? 1 : 0;
            session.mutations().execute(new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.MoveLeader(
                    new studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition(TOPIC, 0),
                    new studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId(target)));
            assertThat(traffic.metadata(session, 0).leader()).as("an answer nobody selected is current: the leader moved").isEqualTo(target);

            FaultRule replay = new FaultRule(new RuleId("replay-metadata"), selector, RequestPhase.BEFORE_SEND,
                    new RuleAction.PatchResponse(List.of(new ResponsePatch.ReplayResponse(SNAPSHOT))));
            assertThat(FaultCapabilities.required(replay)).contains(REPLAY_METADATA);
            session.faults().arm(replay);
            assertThat(traffic.metadata(session, 0))
                    .as("the replayed answer is the one captured: it still names the old leader").isEqualTo(before);
            assertThat(traffic.metadata(session, 0).leader())
                    .as("the replay fired once and changed nothing of the cluster: the next answer names the new leader").isEqualTo(target);
            int back = before.leader();
            session.mutations().execute(new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.MoveLeader(
                    new studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition(TOPIC, 0),
                    new studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId(back)));
            assertThat(traffic.metadata(session, 0).leader())
                    .as("the cluster is still live after a replay: a later move is seen").isEqualTo(back);

            for (String id : List.of("capture-metadata", "replay-metadata")) {
                ScenarioEvent.FaultApplied applied = probe.awaitFirst(ScenarioEvent.FaultApplied.class,
                                f -> f.ruleId().value().equals(id), observationTimeout())
                        .orElseThrow(() -> new AssertionError(id + ": no FaultApplied was recorded"));
                assertThat(applied.phase()).as("%s is recorded at before-send", id).isEqualTo(RequestPhase.BEFORE_SEND);
                long boundary = traffic.lastRecordedSequence(session);
                assertThat(probe.awaitSequence(boundary, observationTimeout()))
                        .as("%s: the trace is delivered; subscription error %s", id, probe.error()).isTrue();
                assertThat(probe.events().stream()
                                .filter(e -> e instanceof ScenarioEvent.ResponseWritten w
                                        && w.requestId().equals(applied.requestId())
                                        && w.causedBy().equals(Optional.of(applied.eventId())))
                                .count())
                        .as("%s: the response recorded for that request is attributed to the fault", id)
                        .isEqualTo(1);
            }
        }
    }
}
