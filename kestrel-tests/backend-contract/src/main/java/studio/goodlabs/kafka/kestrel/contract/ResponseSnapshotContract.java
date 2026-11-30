// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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

    /** The explicit capture: the backend asks its own cluster now, and records that it did. */
    CapabilityId ACQUIRE = new CapabilityId("cluster.mutation.acquire-response-snapshot");

    CapabilityId CAPTURE_COORDINATOR = new CapabilityId("fault.before-send.patch.api-10.capture-response");
    CapabilityId REPLAY_COORDINATOR = new CapabilityId("fault.before-send.patch.api-10.replay-response");

    /** How a client of the cluster learns which broker coordinates a group, as the rehash contract reads it. */
    default Optional<CoordinatorRehashContract.CoordinatorView> snapshotCoordinatorView() {
        return Optional.empty();
    }

    /**
     * A client that follows a coordinator answer, is told by the broker it asked that it is not the coordinator, and asks again:
     * what a real client does with a stale answer. Optional, because only a backend with such a client can show it.
     */
    default Optional<CoordinatorRehashContract.CoordinatorView> snapshotRepairingClientView() {
        return Optional.empty();
    }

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
            ObservationAsserts.assertCausalityOfWindow(session, probe.events());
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

    /**
     * The same, for a FindCoordinator answer, which ORKA's scenarios need stale: a coordinator answer captured before the coordinators
     * are rehashed and replayed after names the old coordinator while the cluster, and the next answer, name the new one, and a client
     * that follows the stale answer is repaired by the next. The rehash is global, so the contract rehashes until the group it captured
     * has moved, which it must eventually do.
     */
    @Test
    default void aCoordinatorAnswerIsCapturedAndReplayedStaleAfterTheCoordinatorsAreRehashed() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(CAPTURE_COORDINATOR), CAPTURE_COORDINATOR + " is not advertised");
        assertThat(createBackend().capabilities().supports(REPLAY_COORDINATOR))
                .as("a capture is advertised only with the replay that gives it meaning").isTrue();
        requireObservation();
        requireArming();
        CoordinatorRehashContract.CoordinatorView view = snapshotCoordinatorView().orElseThrow(() -> new AssertionError(
                "the backend advertises capture and replay of a coordinator answer but its test class supplies no CoordinatorView to prove it"));
        ClusterSpecification spec = new ClusterSpecification(3, List.of(new TopicSpec(TOPIC, 1)), KafkaTarget.of(3, 7));
        String group = "snapshot-group";
        try (ClusterSession session = createBackend().start(spec)) {
            RequestSelector selector = new RequestSelector(new KafkaApiKey((short) 10), java.util.Optional.empty(),
                    java.util.Optional.empty(), java.util.Optional.empty(), new Occurrence(1, OccurrenceScope.CLUSTER));
            FaultRule capture = new FaultRule(new RuleId("capture-coordinator"), selector, RequestPhase.BEFORE_SEND,
                    new RuleAction.PatchResponse(List.of(new ResponsePatch.CaptureResponse(SNAPSHOT))));
            assertThat(FaultCapabilities.required(capture)).contains(CAPTURE_COORDINATOR);
            ArmedRule armed = session.faults().arm(capture);
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.from(armed.replayCursor().getAsLong()));

            int captured = view.coordinatorOf(session, group);
            assertThat(captured).as("a capture delivers a coordinator of the cluster").isBetween(0, 2);
            assertThat(view.coordinatorOf(session, group)).as("and delivers it unchanged: the next, native, answer is the same")
                    .isEqualTo(captured);

            int now = captured;
            for (int rehashes = 0; rehashes < 30 && now == captured; rehashes++) {
                session.mutations().execute(new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.RehashCoordinators());
                now = view.coordinatorOf(session, group);
            }
            assertThat(now).as("rehashing the coordinators moves the group, as a client reads it").isNotEqualTo(captured);

            FaultRule replay = new FaultRule(new RuleId("replay-coordinator"), selector, RequestPhase.BEFORE_SEND,
                    new RuleAction.PatchResponse(List.of(new ResponsePatch.ReplayResponse(SNAPSHOT))));
            assertThat(FaultCapabilities.required(replay)).contains(REPLAY_COORDINATOR);
            session.faults().arm(replay);
            assertThat(view.coordinatorOf(session, group))
                    .as("the replayed answer is the one captured: stale, the old coordinator").isEqualTo(captured);
            assertThat(view.coordinatorOf(session, group))
                    .as("the replay fired once and changed nothing of the cluster: the next answer repairs it").isEqualTo(now);
            final int current = now;
            snapshotRepairingClientView().ifPresent(client -> {
                FaultRule again = new FaultRule(new RuleId("replay-coordinator-again"), selector, RequestPhase.BEFORE_SEND,
                        new RuleAction.PatchResponse(List.of(new ResponsePatch.ReplayResponse(SNAPSHOT))));
                session.faults().arm(again);
                assertThat(client.coordinatorOf(session, group))
                        .as("a client that follows the stale answer is repaired by the next: the broker it was sent to is not the "
                                + "coordinator, and the coordinator it learns afterwards is the current one").isEqualTo(current);
            });
            int before = now;
            int after = now;
            for (int rehashes = 0; rehashes < 30 && after == before; rehashes++) {
                session.mutations().execute(new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.RehashCoordinators());
                after = view.coordinatorOf(session, group);
            }
            assertThat(after).as("the cluster is still live after a replay: a later rehash is still seen").isNotEqualTo(before);

            for (String id : List.of("capture-coordinator", "replay-coordinator")) {
                ScenarioEvent.FaultApplied applied = probe.awaitFirst(ScenarioEvent.FaultApplied.class,
                                f -> f.ruleId().value().equals(id), observationTimeout())
                        .orElseThrow(() -> new AssertionError(id + ": no FaultApplied was recorded"));
                assertThat(applied.phase()).as("%s is recorded at before-send", id).isEqualTo(RequestPhase.BEFORE_SEND);
            }
        }
    }

    /**
     * The premise of a stale-answer race: a request is in flight (held, not answered) while the leader moves twice, and the answer it
     * finally gets is the one the cluster gave before the moves. The snapshot is acquired when the caller chooses, by a request of the
     * backend's own, not captured from a client's, and the acquisition is an event of its own; the response of the held request is
     * withheld, and the response written once it is released is the snapshot. The held requester is not answered until the release; a
     * request nobody selected is answered at once and with the cluster as it is now.
     */
    @Test
    default void aRequestHeldInFlightIsAnsweredWithTheSnapshotAcquiredBeforeTheLeaderMovedTwice() throws Exception {
        CapabilityId withhold = new CapabilityId("fault.before-send.withhold.api-3.signal");
        Assumptions.assumeTrue(createBackend().capabilities().supports(ACQUIRE), ACQUIRE + " is not advertised");
        Assumptions.assumeTrue(createBackend().capabilities().supports(CAPTURE_METADATA), "Metadata replay is not advertised");
        Assumptions.assumeTrue(createBackend().capabilities().supports(withhold), withhold + " is not advertised");
        assertThat(createBackend().capabilities().supports(studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities
                .RESPONSE_SNAPSHOT_ACQUIRED)).as("an acquisition is advertised only with the event that records it").isTrue();
        requireObservation();
        requireArming();
        ResponsePatchContract.PatchTraffic traffic = requireSnapshotTraffic();
        ClusterSpecification spec = new ClusterSpecification(3, List.of(new TopicSpec(TOPIC, 1)), KafkaTarget.of(3, 7));
        try (ClusterSession session = createBackend().start(spec)) {
            int old = traffic.metadata(session, 0).leader();
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());

            session.mutations().execute(new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.AcquireResponseSnapshot(
                    "frozen", new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.AcquireResponseSnapshot.Source.MetadataOf(TOPIC)));
            ScenarioEvent.ResponseSnapshotAcquired acquired = probe.awaitFirst(ScenarioEvent.ResponseSnapshotAcquired.class, observationTimeout())
                    .orElseThrow(() -> new AssertionError("the acquisition was never recorded"));
            assertThat(acquired.snapshot()).isEqualTo("frozen");
            assertThat(acquired.apiKey()).as("it says what it answers: Metadata").isEqualTo(3);

            RequestSelector selector = new RequestSelector(new KafkaApiKey((short) 3), java.util.Optional.empty(),
                    java.util.Optional.empty(), java.util.Optional.empty(), new Occurrence(1, OccurrenceScope.CLUSTER));
            FaultRule held = new FaultRule(new RuleId("held-metadata"), selector, RequestPhase.BEFORE_SEND,
                    new RuleAction.WithholdResponse().replacingWith("frozen"));
            assertThat(FaultCapabilities.required(held)).contains(withhold, REPLAY_METADATA);
            session.faults().arm(held);

            java.util.concurrent.CompletableFuture<ResponsePatchContract.MetadataAnswer> inFlight =
                    // A thread of its own (not the common pool) so it belongs to the test's threads: a harness that has to know
                    // every thread of a run is blocked (LogicalDeadlineDriver) sees it.
                    java.util.concurrent.CompletableFuture.supplyAsync(() -> traffic.metadata(session, 0), task -> {
                        Thread requester = new Thread(task, "snapshot-contract-requester");
                        requester.setDaemon(true);
                        requester.start();
                    });
            // The request has reached the withholding boundary when the backend records that the rule was applied to it; no time is
            // waited for that. The client's own side is then asked, not timed: its request has not been answered.
            ScenarioEvent.FaultApplied withheld = probe.awaitFirst(ScenarioEvent.FaultApplied.class,
                            e -> e.ruleId().equals(held.id()), observationTimeout())
                    .orElseThrow(() -> new AssertionError("the response was never withheld"));
            assertThat(withheld.phase()).isEqualTo(RequestPhase.BEFORE_SEND);
            assertThat(inFlight.isDone()).as("the requester is not answered while its response is withheld").isFalse();

            int first = (old + 1) % 3;
            int second = (old + 2) % 3;
            for (int to : new int[] {first, second}) {
                session.mutations().execute(new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.MoveLeader(
                        new studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition(TOPIC, 0),
                        new studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId(to)));
            }
            assertThat(traffic.metadata(session, 0).leader())
                    .as("a request nobody selected is answered at once with the cluster as it is now").isEqualTo(second);
            assertThat(inFlight.isDone()).as("the withheld requester is still not answered").isFalse();

            session.faults().release(held.id());
            ResponsePatchContract.MetadataAnswer answer = inFlight.get(15, java.util.concurrent.TimeUnit.SECONDS);
            assertThat(answer.leader()).as("the released response is the snapshot: the leader before both moves").isEqualTo(old);
            assertThat(answer.leader()).as("and not the answer of the request's own handling").isNotEqualTo(second);
        }
    }
}
