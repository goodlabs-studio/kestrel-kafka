// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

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

        /** What an OffsetFetch reported for one group: its error code and the committed offset of {@code contract-topic}-0 (-1 for none). */
        record GroupEntry(int code, long offset) {}

        /**
         * ONE OffsetFetch of version 8 naming {@code groups} in this order and asking for {@code contract-topic}-0 of each, written by
         * hand on the wire: the entry of each group, in the order of the answer (a map that keeps it).
         */
        default Map<String, GroupEntry> fetchGroups(ClusterSession session, List<String> groups) {
            throw new AssertionError("the backend advertises a per-group error but its PartialErrorTraffic cannot send a batched OffsetFetch");
        }
    }

    default Optional<PartialErrorTraffic> partialErrorTraffic() {
        return Optional.empty();
    }

    /** Whether {@code capability} is a per-group cell: the entry of one group of a batched OffsetFetch. */
    static boolean isPerGroupId(CapabilityId capability) {
        Matcher cell = PARTIAL.matcher(capability.value());
        return cell.matches() && cell.group(1).equals("9");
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
                .filter(id -> !isPerGroupId(id))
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
                ObservationAsserts.assertCausalityOfWindow(session, probe.events());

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

    String[] BATCH = {"partial-group-a", "partial-group-b", "partial-group-c"};

    private static FaultRule perGroupRule(String id, String group, int code) {
        return new FaultRule(new RuleId(id),
                new RequestSelector(new KafkaApiKey((short) 9), Optional.empty(), Optional.empty(), Optional.of(group),
                        new Occurrence(1, OccurrenceScope.CLUSTER)),
                RequestPhase.BEFORE_APPLY, new RuleAction.ReturnPartitionError(KafkaErrorCode.of(code)));
    }

    /**
     * The per-group cells {@code fault.before-apply.partial-error.api-9.code-N} (ADR-0015 amendment, "group scope of a batched
     * request"): the entity of a batched OffsetFetch is the group, and a rule that selects one group fails only that group's entry.
     *
     * <ul>
     *   <li>Given committed offsets for groups A, B and C and a rule that selects B, when ONE OffsetFetch (version 8) names A, B and C,
     *       then the rule matches (B is among the request's groups), B's entry carries the error and no offset, A's and C's carry
     *       their own offsets, and the answer keeps the order of the request, read exactly as encoded;
     *   <li>the failed group's committed offset is still stored (read through a state witness): the error was answered, nothing erased;
     *   <li>the trace shows the rule matched and applied at {@code BEFORE_APPLY}, and the response recorded for that very request
     *       reports the error under group B and under no other group;
     *   <li>the request counted once: the next request names the same groups and every entry is genuine;
     *   <li>a rule that selects a group the request does not name never matches it.
     * </ul>
     */
    @Test
    default void everyAdvertisedPerGroupErrorFailsOnlyTheSelectedGroupsEntry() {
        List<CapabilityId> advertised = createBackend().capabilities().supported().stream()
                .filter(PartialErrorContract::isPerGroupId)
                .sorted(Comparator.comparing(CapabilityId::value))
                .toList();
        Assumptions.assumeFalse(advertised.isEmpty(), "no per-group error is advertised");
        requireObservation();
        requireArming();
        PartialErrorTraffic traffic = requirePartialErrorTraffic();
        List<String> groups = List.of(BATCH);

        for (CapabilityId capability : advertised) {
            Matcher cell = PARTIAL.matcher(capability.value());
            assertThat(cell.matches()).isTrue();
            String id = capability.value();
            int code = (cell.group(2) == null ? 1 : -1) * Integer.parseInt(cell.group(3));
            FaultRule rule = perGroupRule("per-group-" + code, BATCH[1], code);
            assertThat(FaultCapabilities.required(rule)).as("the rule built for %s needs that capability", id).contains(capability);
            try (ClusterSession session = createBackend().start(twoPartitions())) {
                for (String group : groups) {
                    assertThat(traffic.commitBoth(session, group, 5, 7)).as("the seed commit of %s", group)
                            .containsEntry(0, 0).containsEntry(1, 0);
                }
                // A rule of a group the request does not name never matches it.
                FaultRule absent = perGroupRule("absent-" + code, "partial-group-z", code);
                ArmedRule armedAbsent = session.faults().arm(absent);
                ObservationProbe absentProbe = ObservationProbe.subscribe(session, ReplayPosition.from(armedAbsent.replayCursor().getAsLong()));
                Map<String, PartialErrorTraffic.GroupEntry> untouched = traffic.fetchGroups(session, groups);
                assertThat(untouched.values().stream().map(PartialErrorTraffic.GroupEntry::code).toList())
                        .as("%s: a rule of a group the request does not name acted on it", id).containsOnly(0);
                long boundary = traffic.lastRecordedSequence(session);
                assertThat(absentProbe.awaitSequence(boundary, observationTimeout())).as("%s: the trace is delivered", id).isTrue();
                assertThat(absentProbe.events().stream().filter(e -> e instanceof ScenarioEvent.RuleMatched).count())
                        .as("%s: a group the request does not name is never matched", id).isZero();
                session.faults().disarm(absent.id());

                ArmedRule armed = session.faults().arm(rule);
                ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.from(armed.replayCursor().getAsLong()));

                Map<String, PartialErrorTraffic.GroupEntry> first = traffic.fetchGroups(session, groups);

                assertThat(List.copyOf(first.keySet())).as("%s: the answer keeps the order of the request", id).isEqualTo(groups);
                assertThat(first.get(BATCH[1])).as("%s: the selected group reports the error and no offset", id)
                        .isEqualTo(new PartialErrorTraffic.GroupEntry(code, -1));
                assertThat(first.get(BATCH[0])).as("%s: the first group is fetched normally", id)
                        .isEqualTo(new PartialErrorTraffic.GroupEntry(0, 5));
                assertThat(first.get(BATCH[2])).as("%s: the last group is fetched normally", id)
                        .isEqualTo(new PartialErrorTraffic.GroupEntry(0, 5));
                StateAnswer stored = session.state()
                        .snapshot(StateRequest.unordered(StateQuery.CommittedOffsets.allOf(BATCH[1]))).answer();
                assertThat(stored).isInstanceOf(StateAnswer.Present.class);
                assertThat(((StateValue.CommittedOffsetsValue) ((StateAnswer.Present) stored).value()).offsets())
                        .as("%s: the selected group's committed offset is untouched, the error only answered", id)
                        .containsEntry(new TopicPartition(TOPIC, 0), 5L);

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
                    assertThat(entities.stream().filter(e -> e.error().value() == code).map(ResponseErrors.EntityError::entity).toList())
                            .as("%s: the recorded response reports the error under group B alone", id)
                            .containsExactly(new ResponseErrors.Entity.Group(BATCH[1]));
                    assertThat(written.causedBy()).as("%s: attributed to the fault", id).contains(applied.eventId());
                }
                assertThat(probe.events().stream().filter(e -> e instanceof ScenarioEvent.RuleMatched).count())
                        .as("%s: the request counted once", id).isEqualTo(1);
                ObservationAsserts.assertCausalityOfWindow(session, probe.events());

                Map<String, PartialErrorTraffic.GroupEntry> second = traffic.fetchGroups(session, groups);
                assertThat(second.values().stream().map(PartialErrorTraffic.GroupEntry::code).toList())
                        .as("%s: the rule fires once, so the next request is untouched", id).containsOnly(0);
                assertThat(second.get(BATCH[1]).offset()).as("%s: and B's offset is there", id).isEqualTo(5);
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
