package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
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
         * The high watermark, the last stable offset and the preferred read replica (-1 when the answer names none) a Fetch of
         * {@code contract-topic}-0 from offset 0, written by hand, reports.
         */
        default long[] fetchOffsets(ClusterSession session) {
            throw new AssertionError("the test class supplies no Fetch traffic to prove a watermark patch");
        }
    }

    String GROUP = "patch-group";

    default Optional<PatchTraffic> patchTraffic() {
        return Optional.empty();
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

    private static ResponsePatch patchFor(String op, int dropped) {
        switch (op) {
            case "drop-broker":
                return new ResponsePatch.DropBroker(dropped);
            case "rewrite-broker":
                return new ResponsePatch.RewriteBroker(0, "patched.example", 4242);
            case "set-leader":
                return new ResponsePatch.SetPartitionLeader(TOPIC, 0, -1);
            case "set-partition-error":
                return new ResponsePatch.SetPartitionError(TOPIC, 0, KafkaErrorCode.of(5));
            case "set-partition-replicas":
                return new ResponsePatch.SetPartitionReplicas(TOPIC, 0, List.of(0, 1), List.of(0));
            case "set-throttle":
                return new ResponsePatch.SetThrottle(250);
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
                MetadataAnswer genuine = api == 3 ? traffic.metadata(session, 0) : null;
                int genuineCoordinator = api == 10 ? traffic.findCoordinatorError(session) : -1;
                long[] genuineOffsets = api == 1 ? traffic.fetchOffsets(session) : null;
                int dropped = genuine == null ? -1 : genuine.brokers().keySet().stream().filter(b -> b != 0).findFirst().orElse(-1);
                ResponsePatch patch = patchFor(op, dropped);
                RequestSelector selector = api == 3 || api == 10
                        ? new RequestSelector(new KafkaApiKey((short) api), Optional.empty(), Optional.empty(), Optional.empty(),
                                new Occurrence(1, OccurrenceScope.CLUSTER))
                        : RequestSelector.of(new KafkaApiKey((short) api), TOPIC, 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION));
                FaultRule rule = new FaultRule(new RuleId("patch-" + op), selector, RequestPhase.BEFORE_SEND,
                        new RuleAction.PatchResponse(List.of(patch)));
                assertThat(FaultCapabilities.required(rule)).as("the rule built for %s needs that capability", id).contains(capability);
                ArmedRule armed = session.faults().arm(rule);
                ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.from(armed.replayCursor().getAsLong()));

                if (api == 3) {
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
                    assertThat(traffic.findCoordinatorError(session)).as("%s: the error the patch states for the key", id).isEqualTo(15);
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
                ObservationAsserts.assertOrderAndCausality(probe.events());
            }
        }
    }
}
