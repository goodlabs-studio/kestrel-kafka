package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.event.ResponseErrors;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultCapabilities;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * Required of a backend that advertises {@code fault.before-apply.partial-error.api-N.code-M} (ADR-0015 amendment, "scoped
 * errors"): a rule fails the <em>selected</em> partitions of one request, and the others execute normally. The counting
 * unit stays the request; only the scope of the effect is narrower. A response rewritten after the fact cannot do this, so
 * what the contract reads is what the backend did to the state, with requests written by hand on the wire so that no client
 * interprets a code:
 *
 * <ul>
 *   <li>Given a rule that fails partition 0 of a request that addresses partitions 0 and 1, then partition 0 reports the
 *       error and partition 1 reports none, read exactly as encoded;
 *   <li>the failed partition was <em>not applied</em> and the other <em>was</em>, read through a state witness: the high
 *       watermark of partition 0 is untouched and that of partition 1 moved (a Produce), the committed offset of partition 0
 *       is absent and that of partition 1 is the one committed (an OffsetCommit);
 *   <li>the trace shows the rule armed, matched and applied at {@code BEFORE_APPLY}, and the response recorded for that very
 *       request reports the error for partition 0 and none for partition 1;
 *   <li>the request counted once: the rule fires once, and the next request is untouched and applied in full.
 * </ul>
 *
 * <p>A cell the backend does not advertise is refused with {@link BackendError.CapabilityMissing} naming exactly the id.
 */
public interface PartialErrorContract extends ObservationFixture {

    String TOPIC = "contract-topic";
    String GROUP = "partial-group";

    Pattern PARTIAL = Pattern.compile("fault\\.before-apply\\.partial-error\\.api-(\\d+)\\.code-(neg)?(\\d+)");

    /** How a backend's test class sends one request that addresses partitions 0 and 1, and reads each partition's code. */
    interface PartialErrorTraffic {

        long lastRecordedSequence(ClusterSession session);

        /** One Produce of one record to each of partitions 0 and 1, written by hand on the wire: the code of each, by partition. */
        Map<Integer, Integer> produceBoth(ClusterSession session);

        /** One OffsetCommit of {@code group} for partitions 0 and 1, written by hand on the wire: the code of each, by partition. */
        Map<Integer, Integer> commitBoth(ClusterSession session, String group, long offset0, long offset1);
    }

    default Optional<PartialErrorTraffic> partialErrorTraffic() {
        return Optional.empty();
    }

    /** Whether {@code capability} is a partial error cell. */
    static boolean isPartialErrorId(CapabilityId capability) {
        return PARTIAL.matcher(capability.value()).matches();
    }

    private PartialErrorTraffic requirePartialErrorTraffic() {
        return partialErrorTraffic().orElseThrow(() -> new AssertionError(
                "the backend advertises a partial error but its test class supplies no PartialErrorTraffic to prove it"));
    }

    private static ClusterSpecification twoPartitions() {
        return new ClusterSpecification(1, List.of(new TopicSpec(TOPIC, 2)), KafkaTarget.of(3, 7));
    }

    private static FaultRule partialRule(String id, int api, int code, int nth) {
        Occurrence occurrence = api == 8
                ? new Occurrence(nth, OccurrenceScope.CLUSTER)
                : new Occurrence(nth, OccurrenceScope.TOPIC_PARTITION);
        RequestSelector selector = new RequestSelector(
                new KafkaApiKey((short) api), Optional.of(TOPIC), Optional.of(0), api == 8 ? Optional.of(GROUP) : Optional.empty(), occurrence);
        return new FaultRule(new RuleId(id), selector, RequestPhase.BEFORE_APPLY,
                new RuleAction.ReturnPartitionError(KafkaErrorCode.of(code)));
    }

    private static StateValue.PartitionOffsetsValue offsets(ClusterSession session) {
        StateAnswer answer = session.state()
                .snapshot(StateRequest.unordered(new StateQuery.PartitionOffsets(
                        Set.of(new TopicPartition(TOPIC, 0), new TopicPartition(TOPIC, 1)))))
                .answer();
        assertThat(answer).isInstanceOf(StateAnswer.Present.class);
        return (StateValue.PartitionOffsetsValue) ((StateAnswer.Present) answer).value();
    }

    private static Map<TopicPartition, Long> committed(ClusterSession session) {
        StateAnswer answer = session.state().snapshot(StateRequest.unordered(StateQuery.CommittedOffsets.allOf(GROUP))).answer();
        assertThat(answer).isInstanceOf(StateAnswer.Present.class);
        return ((StateValue.CommittedOffsetsValue) ((StateAnswer.Present) answer).value()).offsets();
    }

    @Test
    default void everyAdvertisedPartialErrorFailsOnlyTheSelectedPartitionAndAppliesTheRest() {
        List<CapabilityId> advertised = createBackend().capabilities().supported().stream()
                .filter(PartialErrorContract::isPartialErrorId)
                .sorted(Comparator.comparing(CapabilityId::value))
                .toList();
        Assumptions.assumeFalse(advertised.isEmpty(), "no partial error is advertised");
        requireObservation();
        requireArming();
        PartialErrorTraffic traffic = requirePartialErrorTraffic();

        for (CapabilityId capability : advertised) {
            Matcher cell = PARTIAL.matcher(capability.value());
            assertThat(cell.matches()).isTrue();
            String id = capability.value();
            int api = Integer.parseInt(cell.group(1));
            int code = (cell.group(2) == null ? 1 : -1) * Integer.parseInt(cell.group(3));
            FaultRule rule = partialRule("partial-" + api + "-" + code, api, code, 1);
            assertThat(FaultCapabilities.required(rule)).as("the rule built for %s needs that capability", id).contains(capability);
            try (ClusterSession session = createBackend().start(twoPartitions())) {
                ArmedRule armed = session.faults().arm(rule);
                ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.from(armed.replayCursor().getAsLong()));

                Map<Integer, Integer> first = api == 0 ? traffic.produceBoth(session) : traffic.commitBoth(session, GROUP, 5, 7);

                assertThat(first).as("%s: the code of each partition, read as encoded", id)
                        .containsEntry(0, code)
                        .containsEntry(1, 0);
                if (api == 0) {
                    StateValue.PartitionOffsetsValue after = offsets(session);
                    assertThat(after.offsets().get(new TopicPartition(TOPIC, 0)).highWatermark())
                            .as("%s: the failed partition was not applied", id).isZero();
                    assertThat(after.offsets().get(new TopicPartition(TOPIC, 1)).highWatermark())
                            .as("%s: the other partition was applied", id).isEqualTo(1);
                } else {
                    Map<TopicPartition, Long> commits = committed(session);
                    assertThat(commits).as("%s: the failed partition was not applied", id)
                            .doesNotContainKey(new TopicPartition(TOPIC, 0));
                    assertThat(commits).as("%s: the other partition was applied", id)
                            .containsEntry(new TopicPartition(TOPIC, 1), 7L);
                }

                ScenarioEvent.FaultApplied applied = probe.awaitFirst(ScenarioEvent.FaultApplied.class, observationTimeout())
                        .orElseThrow(() -> new AssertionError(id + ": no FaultApplied was recorded"));
                assertThat(applied.ruleId()).isEqualTo(rule.id());
                assertThat(applied.phase()).as("%s: it names its phase", id).isEqualTo(RequestPhase.BEFORE_APPLY);
                if (createBackend().capabilities().supports(ObservationCapabilities.RESPONSE_WRITTEN)
                        && createBackend().capabilities().supports(ObservationCapabilities.RESPONSE_ERRORS)) {
                    ScenarioEvent.ResponseWritten written = probe.awaitFirst(
                                    ScenarioEvent.ResponseWritten.class,
                                    w -> w.requestId().equals(applied.requestId()),
                                    observationTimeout())
                            .orElseThrow(() -> new AssertionError(id + ": the faulted request has no recorded response"));
                    List<ResponseErrors.EntityError> entities = written.errors().map(ResponseErrors::entities).orElse(List.of());
                    assertThat(entities).as("%s: the recorded response reports both partitions", id).hasSize(2);
                    assertThat(entities.stream().filter(e -> e.error().value() == code).count())
                            .as("%s: and the error for exactly one of them", id).isEqualTo(1);
                    assertThat(written.causedBy()).as("%s: attributed to the fault", id).contains(applied.eventId());
                }
                ObservationAsserts.assertOrderAndCausality(probe.events());

                Map<Integer, Integer> second = api == 0 ? traffic.produceBoth(session) : traffic.commitBoth(session, GROUP, 9, 11);
                assertThat(second).as("%s: the rule fires once, so the next request is untouched", id)
                        .containsEntry(0, 0).containsEntry(1, 0);
                if (api == 0) {
                    assertThat(offsets(session).offsets().get(new TopicPartition(TOPIC, 0)).highWatermark())
                            .as("%s: and applied in full", id).isEqualTo(1);
                } else {
                    assertThat(committed(session)).as("%s: and applied in full", id)
                            .containsEntry(new TopicPartition(TOPIC, 0), 9L)
                            .containsEntry(new TopicPartition(TOPIC, 1), 11L);
                }
            }
        }
    }

    @Test
    default void whatTheBackendDoesNotAdvertiseIsRefusedNamingExactlyTheMissingId() {
        requireArming();
        Set<CapabilityId> have = createBackend().capabilities().supported();
        FaultRule unproven = partialRule("unproven", 0, 4242, 1);
        Set<CapabilityId> missing = new HashSet<>(FaultCapabilities.required(unproven));
        missing.removeAll(have);
        Assumptions.assumeFalse(missing.isEmpty(), "an unproven code is advertised");
        try (ClusterSession session = createBackend().start(twoPartitions())) {
            assertThatThrownBy(() -> session.faults().arm(unproven))
                    .isInstanceOfSatisfying(BackendError.CapabilityMissing.class,
                            e -> assertThat(e.missing()).isEqualTo(missing));
        }
    }
}
