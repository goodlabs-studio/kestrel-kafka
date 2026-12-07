// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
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
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;

/**
 * Required of a backend that advertises {@code fault.before-send.patch.api-N.<op>} (ADR-0015 amendment, "typed response
 * patches"): a rule changes what the genuine response of one request <em>reports</em>, and nothing of the cluster. Requests are
 * written by hand on the wire and read exactly as encoded:
 *
 * <ul>
 *   <li>given a rule that patches the first answer of an API, then that answer reports what the operation says (a broker
 *       missing, an endpoint rewritten, a leader or an error set, a throttle time) and the next one, with the rule spent, is
 *       the genuine one, equal to what the cluster answered before: the cluster was never changed, only one answer;
 *   <li>the trace shows the rule armed, matched and applied at {@code BEFORE_SEND}, and the response recorded for that very
 *       request is attributed to the fault.
 * </ul>
 */
public interface ResponsePatchContract extends ObservationFixture {

    String TOPIC = "contract-topic";
    Pattern PATCH = Pattern.compile("fault\\.before-send\\.patch\\.api-(\\d+)\\.([a-z-]+)");

    /** What a broker answered to a Metadata request written by hand: its brokers, and the leader and error of partition 0. */
    record MetadataAnswer(Map<Integer, String> brokers, int leader, int partitionError, List<Integer> replicas, List<Integer> isr) {
        public MetadataAnswer(Map<Integer, String> brokers, int leader, int partitionError) {
            this(brokers, leader, partitionError, List.of(leader), List.of(leader));
        }
    }

    /** How a backend's test class asks for metadata and produces by hand on the wire. */
    interface PatchTraffic {

        long lastRecordedSequence(ClusterSession session);

        /** One Metadata request for {@code contract-topic} to the broker at {@code broker} (an index into the bootstrap addresses). */
        MetadataAnswer metadata(ClusterSession session, int broker);

        /** The throttle time of the answer to one Produce of one record to {@code contract-topic}-0, written by hand. */
        int produceThrottleMillis(ClusterSession session);

        /** The error code a FindCoordinator written by hand for {@link #GROUP} is answered with (from version 4, its own entry). */
        default int findCoordinatorError(ClusterSession session) {
            throw new AssertionError("the test class supplies no FindCoordinator traffic to prove a coordinator patch");
        }

        /**
         * The whole entry the answer to one FindCoordinator written by hand for {@link #GROUP} carries, as {@code error:node:host:port}
         * (from version 4, its own entry). A real broker's entry that carries an error names no broker: {@code error:-1::-1}.
         */
        default String findCoordinatorEntry(ClusterSession session) {
            throw new AssertionError("the test class supplies no FindCoordinator entry to prove a coordinator patch");
        }

        /**
         * The high watermark, the last stable offset and the preferred read replica (-1 when the answer names none) a Fetch of
         * {@code contract-topic}-0 from offset 0, written by hand, reports.
         */
        default long[] fetchOffsets(ClusterSession session) {
            throw new AssertionError("the test class supplies no Fetch traffic to prove a watermark patch");
        }

        /**
         * What the answer to ONE request of {@code api}, written by hand and read exactly as encoded, reports, as named fields (a
         * value that is absent from the answer is {@code "-"}; lists are comma separated):
         *
         * <ul>
         *   <li>3 Metadata naming {@code topic}: {@code topicError}, {@code partitionCount}, {@code leader}, {@code leaderEpoch},
         *       {@code replicas}, {@code isr}, {@code offline} (of partition 0) and {@code throttle};
         *   <li>1 Fetch of {@link #TOPIC}-0 from offset 0: {@code partitionError}, {@code hwm}, {@code lso}, {@code logStart},
         *       {@code recordBytes}, {@code preferred} and {@code throttle};
         *   <li>0 Produce of one record to {@link #TOPIC}-0: {@code partitionError} and {@code throttle};
         *   <li>19 CreateTopics of {@link #TOPIC}, which exists: {@code topicError} and {@code throttle}.
         * </ul>
         */
        default java.util.Map<String, String> reported(ClusterSession session, int api, String topic) {
            throw new AssertionError("the test class supplies no traffic to read the fields an answer of API " + api + " reports");
        }

        default java.util.Map<String, String> reported(ClusterSession session, int api) {
            return reported(session, api, TOPIC);
        }
    }

    String GROUP = "patch-group";

    /**
     * Starts watching the session before the traffic that fixes what the cluster answers without a rule. The transport records a response
     * after it has written it (ADR-0006), so the client can hold that answer, and the test can arm a rule and fix its replay cursor, while
     * the response is still to be recorded; the probe would then see a response without the request that caused it.
     */
    private static ResponsesRecorded.Watch watchPreparation(PatchTraffic traffic, ClusterSession session) {
        return ResponsesRecorded.watch(session, () -> traffic.lastRecordedSequence(session));
    }

    /** Returns once every request of the preparation has its response in the observed trace; fails, never proceeds, if it does not. */
    private void settle(ResponsesRecorded.Watch preparation) {
        preparation.await(observationTimeout());
    }

    /**
     * Whether the backend composes a typed error answered before apply with a response patch at before send on one request (ADR-0015
     * amendment "an error answer and a response patch"). The general rule, for every API and every patch: the answer is the error, the patch
     * changes what that answer reports, each rule is recorded as applied once; every other pair of overlapping rules is unchanged (the
     * earliest armed acts alone, the other is only matched).
     */
    default boolean composesErrorAndPatch() {
        return false;
    }

    default Optional<PatchTraffic> patchTraffic() {
        return Optional.empty();
    }

    /** Whether {@code capability} is the predicate that selects a Metadata request by a topic it names. */
    static boolean isTopicMatchId(CapabilityId capability) {
        return capability.value().equals("fault.match.api-3.topic");
    }

    /** Whether {@code capability} is a response patch cell. */
    static boolean isPatchId(CapabilityId capability) {
        return PATCH.matcher(capability.value()).matches() && !FrameCorruptionContract.isCorruptionId(capability)
                && !ResponseSnapshotContract.isSnapshotId(capability);
    }

    private PatchTraffic requirePatchTraffic() {
        return patchTraffic().orElseThrow(() -> new AssertionError(
                "the backend advertises a response patch but its test class supplies no PatchTraffic to prove it"));
    }

    /** The cells whose effect is read as the named fields of {@link PatchTraffic#reported}, beside the ones with a read of their own. */
    private static boolean readAsFields(int api, String op) {
        switch (op) {
            case "set-topic-error", "set-leader-epoch", "advance-leader-epoch", "append-partition-replicas", "set-offline-replicas", "set-log-start-offset", "strip-records",
                    "set-controller-id":
                return true;
            case "set-partition-error":
                return api == 0 || api == 1;
            case "set-throttle":
                return api != 0;
            default:
                return false;
        }
    }

    /** What the patch of {@code op} makes the answer report, beside everything it reports as the cluster answered. */
    private static Map<String, String> changesOf(int api, String op, Map<String, String> genuine) {
        switch (op) {
            case "set-topic-error":
                return Map.of("topicError", "3", "partitionCount", "0", "leader", "-", "leaderEpoch", "-", "replicas", "-", "isr", "-",
                        "offline", "-");
            case "set-leader-epoch":
                return Map.of("leaderEpoch", "77");
            case "advance-leader-epoch":
                return Map.of("leaderEpoch", Integer.toString(Math.addExact(Integer.parseInt(genuine.get("leaderEpoch")), 5)));
            case "append-partition-replicas":
                return Map.of("replicas", genuine.get("replicas") + ",7");
            case "set-offline-replicas":
                return Map.of("offline", "7");
            case "set-partition-error":
                return Map.of("partitionError", api == 1 ? "1" : "19");
            case "set-log-start-offset":
                return Map.of("logStart", "3");
            case "strip-records":
                return Map.of("recordBytes", "0");
            case "set-throttle":
                return Map.of("throttle", "250");
            case "set-controller-id":
                return Map.of("controller", "0");
            default:
                throw new AssertionError("the patch operation " + op + " is not read as fields");
        }
    }

    private static ResponsePatch patchFor(int api, String op, int dropped) {
        switch (op) {
            case "set-topic-error":
                return new ResponsePatch.SetTopicError(TOPIC, KafkaErrorCode.of(3));
            case "set-leader-epoch":
                return new ResponsePatch.SetLeaderEpoch(TOPIC, 0, 77);
            case "advance-leader-epoch":
                return new ResponsePatch.AdvanceLeaderEpoch(TOPIC, 0, 5);
            case "append-partition-replicas":
                return new ResponsePatch.AppendPartitionReplicas(TOPIC, 0, List.of(7));
            case "set-offline-replicas":
                return new ResponsePatch.SetOfflineReplicas(TOPIC, 0, List.of(7));
            case "set-log-start-offset":
                return new ResponsePatch.SetLogStartOffset(TOPIC, 0, 3);
            case "strip-records":
                return new ResponsePatch.StripRecords(TOPIC, 0);
            case "drop-broker":
                return new ResponsePatch.DropBroker(dropped);
            case "rewrite-broker":
                return new ResponsePatch.RewriteBroker(0, "patched.example", 4242);
            case "set-leader":
                return new ResponsePatch.SetPartitionLeader(TOPIC, 0, -1);
            case "set-partition-error":
                return new ResponsePatch.SetPartitionError(TOPIC, 0, KafkaErrorCode.of(api == 1 ? 1 : api == 0 ? 19 : 5));
            case "set-partition-replicas":
                return new ResponsePatch.SetPartitionReplicas(TOPIC, 0, List.of(0, 1), List.of(0));
            case "set-throttle":
                return new ResponsePatch.SetThrottle(250);
            case "set-controller-id":
                return new ResponsePatch.SetControllerId(0);
            case "set-coordinator-error":
                return new ResponsePatch.SetCoordinatorError(GROUP, KafkaErrorCode.of(15));
            case "set-high-watermark":
                return new ResponsePatch.SetHighWatermark(TOPIC, 0, 4242);
            case "set-last-stable-offset":
                return new ResponsePatch.SetLastStableOffset(TOPIC, 0, 4141);
            case "set-preferred-read-replica":
                return new ResponsePatch.SetPreferredReadReplica(TOPIC, 0, 7);
            default:
                throw new AssertionError("the patch operation " + op + " has no case in this contract, so it cannot be proven");
        }
    }

    @Test
    default void everyAdvertisedPatchChangesOnlyWhatOneAnswerReports() {
        List<CapabilityId> advertised = createBackend().capabilities().supported().stream()
                .filter(ResponsePatchContract::isPatchId)
                .sorted(Comparator.comparing(CapabilityId::value))
                .toList();
        Assumptions.assumeFalse(advertised.isEmpty(), "no response patch is advertised");
        requireObservation();
        requireArming();
        PatchTraffic traffic = requirePatchTraffic();

        for (CapabilityId capability : advertised) {
            Matcher cell = PATCH.matcher(capability.value());
            assertThat(cell.matches()).isTrue();
            String id = capability.value();
            int api = Integer.parseInt(cell.group(1));
            String op = cell.group(2);
            ClusterSpecification two = new ClusterSpecification(
                    2, List.of(new TopicSpec(TOPIC, 1)), KafkaTarget.of(3, 7));
            try (ClusterSession session = createBackend().start(two)) {
                ResponsesRecorded.Watch preparation = watchPreparation(traffic, session);
                boolean fields = readAsFields(api, op);
                Map<String, String> genuineFields = null;
                if (fields) {
                    if (api == 1) {
                        traffic.reported(session, 0); // the log has a record to hand out or to leave out
                    }
                    genuineFields = traffic.reported(session, api);
                }
                MetadataAnswer genuine = api == 3 && !fields ? traffic.metadata(session, 0) : null;
                int genuineCoordinator = api == 10 ? traffic.findCoordinatorError(session) : -1;
                long[] genuineOffsets = api == 1 ? traffic.fetchOffsets(session) : null;
                int dropped = genuine == null ? -1 : genuine.brokers().keySet().stream().filter(b -> b != 0).findFirst().orElse(-1);
                ResponsePatch patch = patchFor(api, op, dropped);
                RequestSelector selector = api == 3 || api == 10 || api == 19 || api == 60
                        ? new RequestSelector(new KafkaApiKey((short) api), Optional.empty(), Optional.empty(), Optional.empty(),
                                new Occurrence(1, OccurrenceScope.CLUSTER))
                        : RequestSelector.of(new KafkaApiKey((short) api), TOPIC, 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION));
                FaultRule rule = new FaultRule(new RuleId("patch-" + op), selector, RequestPhase.BEFORE_SEND,
                        new RuleAction.PatchResponse(List.of(patch)));
                assertThat(FaultCapabilities.required(rule)).as("the rule built for %s needs that capability", id).contains(capability);
                settle(preparation);
                ArmedRule armed = session.faults().arm(rule);
                ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.from(armed.replayCursor().getAsLong()));

                if (fields) {
                    Map<String, String> expected = new java.util.LinkedHashMap<>(genuineFields);
                    expected.putAll(changesOf(api, op, genuineFields));
                    assertThat(expected).as("%s: the patch changes something the cluster's own answer reports", id).isNotEqualTo(genuineFields);
                    assertThat(traffic.reported(session, api))
                            .as("%s: the answer reports what the patch says and everything else as the cluster answered", id)
                            .isEqualTo(expected);
                    assertThat(traffic.reported(session, api))
                            .as("%s: the rule fired once and the cluster was never changed: the next answer is the genuine one", id)
                            .isEqualTo(genuineFields);
                } else if (api == 3) {
                    MetadataAnswer patched = traffic.metadata(session, 0);
                    switch (op) {
                        case "drop-broker":
                            assertThat(patched.brokers().keySet()).as("%s: the broker is missing from the answer", id)
                                    .doesNotContain(dropped).hasSize(genuine.brokers().size() - 1);
                            break;
                        case "rewrite-broker":
                            assertThat(patched.brokers()).as("%s: the endpoint is rewritten in the answer", id)
                                    .containsEntry(0, "patched.example:4242");
                            break;
                        case "set-leader":
                            assertThat(patched.leader()).as("%s: the leader is the one the patch states: none, as in an election window (the cluster's own leader is untouched, the next answer shows it)", id).isEqualTo(-1);
                            break;
                        case "set-partition-replicas":
                            assertThat(patched.replicas()).as("%s: the replicas the patch states, a follower among them", id).containsExactly(0, 1);
                            assertThat(patched.isr()).as("%s: the in-sync replicas the patch states", id).containsExactly(0);
                            assertThat(patched.leader()).as("%s: the leader is the cluster's own", id).isEqualTo(genuine.leader());
                            break;
                        default:
                            assertThat(patched.partitionError()).as("%s: the error the patch states", id).isEqualTo(5);
                    }
                    assertThat(traffic.metadata(session, 0))
                            .as("%s: the rule fired once and the cluster was never changed: the next answer is the genuine one", id)
                            .isEqualTo(genuine);
                } else if (api == 10) {
                    assertThat(traffic.findCoordinatorEntry(session))
                            .as("%s: the error the patch states for the key, and the entry names no broker, as a real broker's error entry does (G24)", id)
                            .isEqualTo("15:-1::-1");
                    assertThat(traffic.findCoordinatorError(session))
                            .as("%s: the rule fired once and the cluster was never changed: the next answer is the genuine one", id)
                            .isEqualTo(genuineCoordinator);
                } else if (api == 1) {
                    long[] patched = traffic.fetchOffsets(session);
                    assertThat(genuineOffsets[2]).as("%s: the cluster names no preferred replica of its own", id).isEqualTo(-1);
                    if (op.equals("set-preferred-read-replica")) {
                        assertThat(patched[2]).as("%s: the replica the patch states", id).isEqualTo(7);
                        assertThat(patched[0]).as("%s: the high watermark is the cluster's own", id).isEqualTo(genuineOffsets[0]);
                        assertThat(patched[1]).as("%s: the last stable offset is the cluster's own", id).isEqualTo(genuineOffsets[1]);
                    } else if (op.equals("set-high-watermark")) {
                        assertThat(patched[0]).as("%s: the high watermark the patch states", id).isEqualTo(4242);
                        assertThat(patched[1]).as("%s: the last stable offset is the cluster's own", id).isEqualTo(genuineOffsets[1]);
                        assertThat(patched[2]).as("%s: no replica hint is added", id).isEqualTo(-1);
                    } else {
                        assertThat(patched[1]).as("%s: the last stable offset the patch states", id).isEqualTo(4141);
                        assertThat(patched[0]).as("%s: the high watermark is the cluster's own", id).isEqualTo(genuineOffsets[0]);
                    }
                    assertThat(traffic.fetchOffsets(session))
                            .as("%s: the rule fired once and the log was never changed: the next answer is the genuine one", id)
                            .isEqualTo(genuineOffsets);
                } else {
                    assertThat(traffic.produceThrottleMillis(session)).as("%s: the throttle time the patch states", id).isEqualTo(250);
                    assertThat(traffic.produceThrottleMillis(session))
                            .as("%s: the rule fired once: the next answer carries no throttle", id).isZero();
                }

                ScenarioEvent.FaultApplied applied = probe.awaitFirst(ScenarioEvent.FaultApplied.class, observationTimeout())
                        .orElseThrow(() -> new AssertionError(id + ": no FaultApplied was recorded"));
                assertThat(applied.ruleId()).isEqualTo(rule.id());
                assertThat(applied.phase()).as("%s: it names its phase", id).isEqualTo(RequestPhase.BEFORE_SEND);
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
                ObservationAsserts.assertCausalityOfWindow(session, probe.events());
            }
        }
    }
    private static ClusterSpecification twoTopics() {
        return new ClusterSpecification(2, List.of(new TopicSpec(TOPIC, 1), new TopicSpec("other-topic", 1)), KafkaTarget.of(3, 7));
    }

    private static RequestSelector metadataOf(Optional<String> topic, Occurrence occurrence) {
        return new RequestSelector(new KafkaApiKey((short) 3), topic, Optional.empty(), Optional.empty(), occurrence);
    }

    private static long count(List<ScenarioEvent> events, Class<? extends ScenarioEvent> type) {
        return events.stream().filter(type::isInstance).count();
    }

    private static boolean advertises(ClusterBackend backend, String id) {
        return backend.capabilities().supports(new CapabilityId(id));
    }

    /**
     * Selecting a Metadata request by a topic (ADR-0005 amendment of #56, {@code fault.match.api-3.topic}): the request is what is
     * matched and counted, never the topic, so a rule that names a topic is matched by the requests that name it, once however many
     * topics a request names, and not by one that names another or none.
     */
    @Test
    default void aMetadataRuleThatNamesATopicIsMatchedOnlyByTheRequestsThatNameIt() {
        Assumptions.assumeTrue(advertises(createBackend(), "fault.match.api-3.topic")
                && advertises(createBackend(), "fault.before-send.patch.api-3.set-topic-error"), "no Metadata topic selector is advertised");
        requireObservation();
        requireArming();
        PatchTraffic traffic = requirePatchTraffic();
        try (ClusterSession session = createBackend().start(twoTopics())) {
            ResponsesRecorded.Watch preparation = watchPreparation(traffic, session);
            Map<String, String> genuine = traffic.reported(session, 3, TOPIC);
            Map<String, String> genuineOther = traffic.reported(session, 3, "other-topic");
            FaultRule rule = new FaultRule(new RuleId("named-topic"),
                    metadataOf(Optional.of(TOPIC), new Occurrence(1, OccurrenceScope.CLUSTER)), RequestPhase.BEFORE_SEND,
                    new RuleAction.PatchResponse(List.of(new ResponsePatch.SetTopicError(TOPIC, KafkaErrorCode.of(3)))));
            assertThat(FaultCapabilities.required(rule)).extracting(CapabilityId::value).contains("fault.match.api-3.topic");
            settle(preparation);
            ArmedRule armed = session.faults().arm(rule);
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.from(armed.replayCursor().getAsLong()));

            assertThat(traffic.reported(session, 3, "other-topic")).as("a request that names another topic is not matched")
                    .isEqualTo(genuineOther);
            Map<String, String> patched = traffic.reported(session, 3, TOPIC);
            assertThat(patched.get("topicError")).as("the request that names the topic is matched and answered with the patch").isEqualTo("3");
            assertThat(patched.get("partitionCount")).as("a topic that is answered with an error lists no partitions").isEqualTo("0");
            assertThat(traffic.reported(session, 3, TOPIC)).as("the rule fired once and the cluster is unchanged").isEqualTo(genuine);

            long boundary = traffic.lastRecordedSequence(session);
            assertThat(probe.awaitSequence(boundary, observationTimeout())).isTrue();
            assertThat(count(probe.events(), ScenarioEvent.RuleMatched.class))
                    .as("exactly one request matched: the one that named the topic").isEqualTo(1);
            assertThat(count(probe.events(), ScenarioEvent.FaultApplied.class)).isEqualTo(1);
        }
    }

    /** A Metadata request names no partition and is never counted per entity, so a rule that says otherwise is refused, not ignored. */
    @Test
    default void aMetadataRuleThatNamesAPartitionOrCountsPerPartitionIsRefused() {
        Assumptions.assumeTrue(advertises(createBackend(), "fault.match.api-3.topic")
                && advertises(createBackend(), "fault.before-send.patch.api-3.set-topic-error"), "no Metadata topic selector is advertised");
        requireArming();
        ResponsePatch patch = new ResponsePatch.SetTopicError(TOPIC, KafkaErrorCode.of(3));
        try (ClusterSession session = createBackend().start(twoTopics())) {
            FaultRule withPartition = new FaultRule(new RuleId("meta-partition"),
                    new RequestSelector(new KafkaApiKey((short) 3), Optional.of(TOPIC), Optional.of(0), Optional.empty(),
                            new Occurrence(1, OccurrenceScope.CLUSTER)),
                    RequestPhase.BEFORE_SEND, new RuleAction.PatchResponse(List.of(patch)));
            assertThatThrownBy(() -> session.faults().arm(withPartition))
                    .as("a Metadata request names no partition").isInstanceOf(BackendError.InvalidArgument.class);
            FaultRule perPartition = new FaultRule(new RuleId("meta-per-partition"),
                    metadataOf(Optional.of(TOPIC), new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)), RequestPhase.BEFORE_SEND,
                    new RuleAction.PatchResponse(List.of(patch)));
            assertThatThrownBy(() -> session.faults().arm(perPartition))
                    .as("a request is never counted per entity").isInstanceOf(BackendError.InvalidArgument.class);
        }
    }

    /**
     * A patch on every answer (the lifetime {@code fault.lifetime.persistent} of ADR-0015) is bounded by its disarm: while it is armed
     * every Metadata answer is patched and each is recorded, and once it is disarmed the next answer is the cluster's own and the
     * rule records nothing more.
     */
    @Test
    default void aPersistentPatchChangesEveryAnswerUntilItIsDisarmed() {
        Assumptions.assumeTrue(advertises(createBackend(), "fault.lifetime.persistent")
                && advertises(createBackend(), "fault.before-send.patch.api-3.set-topic-error"), "no persistent patch is advertised");
        requireObservation();
        requireArming();
        PatchTraffic traffic = requirePatchTraffic();
        try (ClusterSession session = createBackend().start(twoTopics())) {
            ResponsesRecorded.Watch preparation = watchPreparation(traffic, session);
            Map<String, String> genuine = traffic.reported(session, 3, TOPIC);
            FaultRule rule = new FaultRule(new RuleId("every-answer"),
                    metadataOf(Optional.empty(), Occurrence.persistent(1, OccurrenceScope.CLUSTER)), RequestPhase.BEFORE_SEND,
                    new RuleAction.PatchResponse(List.of(new ResponsePatch.SetTopicError(TOPIC, KafkaErrorCode.of(3)))));
            assertThat(FaultCapabilities.required(rule)).extracting(CapabilityId::value).contains("fault.lifetime.persistent");
            settle(preparation);
            ArmedRule armed = session.faults().arm(rule);
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.from(armed.replayCursor().getAsLong()));
            for (int i = 0; i < 3; i++) {
                assertThat(traffic.reported(session, 3, TOPIC).get("topicError")).as("answer %d while the rule is armed", i + 1).isEqualTo("3");
            }
            session.faults().disarm(rule.id());
            assertThat(traffic.reported(session, 3, TOPIC)).as("once disarmed the answer is the cluster's own, which never changed")
                    .isEqualTo(genuine);
            assertThat(traffic.reported(session, 3, TOPIC)).isEqualTo(genuine);
            long boundary = traffic.lastRecordedSequence(session);
            assertThat(probe.awaitSequence(boundary, observationTimeout())).isTrue();
            assertThat(count(probe.events(), ScenarioEvent.FaultApplied.class))
                    .as("the rule was applied to the three answers it was armed for and to no other").isEqualTo(3);
        }
    }

    /**
     * A truncating election, as one answer (G13): the partition's error, its high watermark, its last stable offset, its log start
     * offset and no records, in a single Fetch answer of a single rule, while the log is as it was and the next answer is the genuine one.
     */
    @Test
    default void aTruncatingElectionIsOneFetchAnswer() {
        List<String> cells = List.of("set-partition-error", "set-high-watermark", "set-last-stable-offset", "set-log-start-offset", "strip-records");
        Assumptions.assumeTrue(cells.stream().allMatch(op -> advertises(createBackend(), "fault.before-send.patch.api-1." + op)),
                "the cells of a truncating election are not all advertised");
        requireObservation();
        requireArming();
        PatchTraffic traffic = requirePatchTraffic();
        try (ClusterSession session = createBackend().start(twoTopics())) {
            ResponsesRecorded.Watch preparation = watchPreparation(traffic, session);
            traffic.reported(session, 0);
            traffic.reported(session, 0);
            Map<String, String> genuine = traffic.reported(session, 1);
            assertThat(genuine).containsEntry("hwm", "2").containsEntry("partitionError", "0");
            assertThat(genuine.get("recordBytes")).isNotEqualTo("0");
            FaultRule rule = new FaultRule(new RuleId("truncating-election"),
                    RequestSelector.of(new KafkaApiKey((short) 1), TOPIC, 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)),
                    RequestPhase.BEFORE_SEND, new RuleAction.PatchResponse(List.of(
                            new ResponsePatch.SetPartitionError(TOPIC, 0, KafkaErrorCode.of(1)),
                            new ResponsePatch.SetHighWatermark(TOPIC, 0, 1),
                            new ResponsePatch.SetLastStableOffset(TOPIC, 0, 1),
                            new ResponsePatch.SetLogStartOffset(TOPIC, 0, 0),
                            new ResponsePatch.StripRecords(TOPIC, 0))));
            settle(preparation);
            ArmedRule armed = session.faults().arm(rule);
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.from(armed.replayCursor().getAsLong()));
            Map<String, String> patched = traffic.reported(session, 1);
            assertThat(patched).as("one answer carries the error, both watermarks, the log start and no records")
                    .containsEntry("partitionError", "1").containsEntry("hwm", "1").containsEntry("lso", "1")
                    .containsEntry("logStart", "0").containsEntry("recordBytes", "0");
            assertThat(traffic.reported(session, 1)).as("the log was not touched: the next answer is the genuine one").isEqualTo(genuine);
            long boundary = traffic.lastRecordedSequence(session);
            assertThat(probe.awaitSequence(boundary, observationTimeout())).isTrue();
            assertThat(count(probe.events(), ScenarioEvent.FaultApplied.class)).as("one rule, one application").isEqualTo(1);
        }
    }

    /** A patch for an API whose answer cannot carry the field is refused naming the capability it lacks, and nothing is armed. */
    @Test
    default void aPatchForAnApiThatCannotCarryTheFieldIsRefusedNamingTheCapability() {
        requireArming();
        record Case(int api, ResponsePatch patch, String id) { }
        List<Case> cases = List.of(
                new Case(3, new ResponsePatch.StripRecords(TOPIC, 0), "fault.before-send.patch.api-3.strip-records"),
                new Case(1, new ResponsePatch.SetTopicError(TOPIC, KafkaErrorCode.of(3)), "fault.before-send.patch.api-1.set-topic-error"),
                new Case(0, new ResponsePatch.SetOfflineReplicas(TOPIC, 0, List.of(7)), "fault.before-send.patch.api-0.set-offline-replicas"));
        try (ClusterSession session = createBackend().start(twoTopics())) {
            for (Case c : cases) {
                if (advertises(createBackend(), c.id())) {
                    continue;
                }
                RequestSelector selector = c.api() == 3
                        ? metadataOf(Optional.empty(), new Occurrence(1, OccurrenceScope.CLUSTER))
                        : RequestSelector.of(new KafkaApiKey((short) c.api()), TOPIC, 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION));
                FaultRule rule = new FaultRule(new RuleId("refused-" + c.api()), selector, RequestPhase.BEFORE_SEND,
                        new RuleAction.PatchResponse(List.of(c.patch())));
                assertThatThrownBy(() -> session.faults().arm(rule))
                        .as("%s is refused, never armed and ignored", c.id())
                        .isInstanceOfSatisfying(BackendError.CapabilityMissing.class,
                                e -> assertThat(e.missing()).extracting(CapabilityId::value).contains(c.id()));
            }
        }
    }

    private static FaultRule produceRule(String id, RequestPhase phase, RuleAction action) {
        return new FaultRule(new RuleId(id), RequestSelector.of(new KafkaApiKey((short) 0), TOPIC, 0,
                new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)), phase, action);
    }

    /**
     * Given a typed error answered before apply and a response patch at before send that both match one Produce, whichever was armed first,
     * the answer is the error and carries the patch's throttle, both rules are recorded as applied once (the patch when the answer is written),
     * and the next answer is the cluster's own. Given two patches, or two errors, the earliest armed acts alone and the other is only matched
     * (the rule of ADR-0015 section 8, unchanged).
     */
    @Test
    default void anErrorAnswerAndAResponsePatchComposeAndEveryOtherOverlapIsTheEarliestArmedAlone() {
        CapabilityId error6 = new CapabilityId("fault.before-apply.error.api-0.code-6");
        CapabilityId error7 = new CapabilityId("fault.before-apply.error.api-0.code-7");
        CapabilityId throttle = new CapabilityId("fault.before-send.patch.api-0.set-throttle");
        Assumptions.assumeTrue(createBackend().capabilities().supports(error6) && createBackend().capabilities().supports(error7)
                && createBackend().capabilities().supports(throttle), "no Produce error and throttle patch to overlap");
        requireObservation();
        requireArming();
        PatchTraffic traffic = requirePatchTraffic();
        Assumptions.assumeTrue(composesErrorAndPatch(), "the backend does not advertise the composition");
        RuleAction err6 = new RuleAction.ReturnError(KafkaErrorCode.of(6));
        RuleAction err7 = new RuleAction.ReturnError(KafkaErrorCode.of(7));
        RuleAction slow = new RuleAction.PatchResponse(List.of(new ResponsePatch.SetThrottle(250)));
        RuleAction slower = new RuleAction.PatchResponse(List.of(new ResponsePatch.SetThrottle(500)));
        ClusterSpecification two = new ClusterSpecification(2, List.of(new TopicSpec(TOPIC, 1)), KafkaTarget.of(3, 7));
        record Overlap(String name, FaultRule first, FaultRule second, String error, String throttle, int applied) { }
        List<Overlap> overlaps = List.of(
                new Overlap("the error armed first, then the patch",
                        produceRule("e", RequestPhase.BEFORE_APPLY, err6), produceRule("t", RequestPhase.BEFORE_SEND, slow), "6", "250", 2),
                new Overlap("the patch armed first, then the error",
                        produceRule("t", RequestPhase.BEFORE_SEND, slow), produceRule("e", RequestPhase.BEFORE_APPLY, err6), "6", "250", 2),
                new Overlap("two patches: the earliest armed alone",
                        produceRule("t1", RequestPhase.BEFORE_SEND, slow), produceRule("t2", RequestPhase.BEFORE_SEND, slower), "0", "250", 1),
                new Overlap("two errors: the earliest armed alone",
                        produceRule("e1", RequestPhase.BEFORE_APPLY, err6), produceRule("e2", RequestPhase.BEFORE_APPLY, err7), "6", "0", 1));
        for (Overlap overlap : overlaps) {
            try (ClusterSession session = createBackend().start(two)) {
                ArmedRule armed = session.faults().arm(overlap.first());
                session.faults().arm(overlap.second());
                ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.from(armed.replayCursor().getAsLong()));
                java.util.Map<String, String> answer = traffic.reported(session, 0);
                assertThat(answer.get("partitionError")).as("%s: the error the answer reports", overlap.name()).isEqualTo(overlap.error());
                assertThat(answer.get("throttle")).as("%s: the throttle the answer reports", overlap.name()).isEqualTo(overlap.throttle());
                long boundary = traffic.lastRecordedSequence(session);
                assertThat(probe.awaitSequence(boundary, observationTimeout()))
                        .as("%s: the trace is delivered; subscription error %s", overlap.name(), probe.error()).isTrue();
                assertThat(count(probe.events(), ScenarioEvent.FaultApplied.class))
                        .as("%s: the rules that acted are recorded as applied, and only those", overlap.name()).isEqualTo(overlap.applied());
                assertThat(count(probe.events(), ScenarioEvent.RuleMatched.class))
                        .as("%s: both rules matched the one request, whether or not they acted", overlap.name()).isEqualTo(2);
            }
        }
    }
}
