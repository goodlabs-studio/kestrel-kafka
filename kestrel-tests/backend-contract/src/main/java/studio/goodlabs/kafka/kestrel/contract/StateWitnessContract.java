// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * Required of a backend that advertises state inspection (ADR-0006 section 3, ADR-0012; #62):
 * {@code state.inspection}, one capability per witness kind ({@code state.read.committed-offsets},
 * {@code .partition-offsets}, {@code .log}) and the guarantee {@code state.guarantee.at-least-frontier}.
 * Each test applies only to the capability it proves, and a backend that does not advertise one must refuse
 * the read with {@link BackendError.CapabilityMissing} instead of answering, or answering weaker.
 *
 * <p>The state is made by ordinary traffic, through the {@link StateTraffic} the backend's test class
 * supplies; advertising any of these without one fails. Nothing is advertised for
 * {@code state.guarantee.atomic-at-frontier}: it has no contract yet, so no backend may claim it, and a
 * request that needs it is refused.
 */
public interface StateWitnessContract extends BackendContractFixture {

    TopicPartition PARTITION = new TopicPartition("contract-topic", 0);
    CapabilityId COMMITTED = StateQuery.capabilityOf("committed-offsets");
    CapabilityId PARTITION_OFFSETS = StateQuery.capabilityOf("partition-offsets");
    CapabilityId LOG = StateQuery.capabilityOf("log");
    CapabilityId AT_LEAST = ConsistencyGuarantee.AT_LEAST_FRONTIER.capability();
    CapabilityId ATOMIC = ConsistencyGuarantee.ATOMIC_AT_FRONTIER.capability();

    default Optional<StateTraffic> stateTraffic() {
        return Optional.empty();
    }

    private boolean advertised(CapabilityId id) {
        return createBackend().capabilities().supports(id);
    }

    private void assumeAdvertised(CapabilityId id) {
        Assumptions.assumeTrue(advertised(id), id + " is not advertised, so its contract does not apply");
    }

    private StateTraffic requireTraffic() {
        return stateTraffic().orElseThrow(() -> new AssertionError(
                "the backend advertises state inspection but its test class supplies no StateTraffic to prove it"));
    }

    private static StateRequest unordered(StateQuery query) {
        return StateRequest.unordered(query);
    }

    private static StateValue valueOf(StateSnapshot snapshot) {
        assertThat(snapshot.answer()).as("the backend has the state").isInstanceOf(StateAnswer.Present.class);
        return ((StateAnswer.Present) snapshot.answer()).value();
    }

    private static StateValue.PartitionOffset offsetsOf(StateSnapshot snapshot) {
        StateValue.PartitionOffsetsValue value = (StateValue.PartitionOffsetsValue) valueOf(snapshot);
        assertThat(value.offsets()).containsOnlyKeys(PARTITION);
        return value.offsets().get(PARTITION);
    }

    private static List<String> keys(int count) {
        List<String> keys = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            keys.add("k" + i);
        }
        return keys;
    }

    private static List<String> keysOf(StateValue.LogValue log) {
        List<String> keys = new ArrayList<>();
        for (StateValue.LogRecord record : log.records()) {
            keys.add(new String(record.key(), StandardCharsets.UTF_8));
        }
        return keys;
    }

    // --- what is not advertised is refused, never answered ---

    @Test
    default void everyKindOrGuaranteeTheBackendDoesNotAdvertiseIsRefusedWithCapabilityMissing() {
        ClusterBackend backend = createBackend();
        Map<CapabilityId, StateRequest> reads = Map.of(
                COMMITTED, unordered(StateQuery.CommittedOffsets.allOf("some-group")),
                PARTITION_OFFSETS, unordered(new StateQuery.PartitionOffsets(Set.of(PARTITION))),
                LOG, unordered(new StateQuery.LogRead(PARTITION, 10, ReadIsolation.READ_UNCOMMITTED)),
                AT_LEAST, new StateRequest(new StateQuery.PartitionOffsets(Set.of(PARTITION)), ConsistencyGuarantee.AT_LEAST_FRONTIER),
                ATOMIC, new StateRequest(new StateQuery.PartitionOffsets(Set.of(PARTITION)), ConsistencyGuarantee.ATOMIC_AT_FRONTIER));
        try (ClusterSession session = backend.start(sampleSpec())) {
            reads.forEach((capability, request) -> {
                if (backend.capabilities().supports(capability)
                        && backend.capabilities().supports(CoreCapabilities.STATE_INSPECTION)) {
                    return;
                }
                assertThatThrownBy(() -> session.state().snapshot(request))
                        .as("a read that needs %s, which is not advertised", capability)
                        .isInstanceOfSatisfying(BackendError.CapabilityMissing.class, e ->
                                assertThat(e.missing()).as("the refusal names what is missing").isNotEmpty());
            });
        }
    }

    @Test
    default void noStateCapabilityIsAdvertisedWithoutStateInspection() {
        ClusterBackend backend = createBackend();
        boolean any = backend.capabilities().supported().stream().anyMatch(c -> c.value().startsWith("state.read.")
                || c.value().startsWith("state.guarantee."));
        Assumptions.assumeTrue(any, "no state kind or guarantee is advertised");

        assertThat(backend.capabilities().supports(CoreCapabilities.STATE_INSPECTION))
                .as("a witness kind or a guarantee needs the general capability as well as its own").isTrue();
    }

    @Test
    default void theBackendNeverClaimsAnAtomicGuaranteeThatHasNoContract() {
        assertThat(createBackend().capabilities().supports(ATOMIC))
                .as("%s has no contract, so no backend may advertise it", ATOMIC).isFalse();
    }

    // --- committed offsets ---

    @Test
    default void aGroupThatNeverCommittedHasNoCommittedOffsetAndItIsNotZero() {
        assumeAdvertised(COMMITTED);
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            StateSnapshot snapshot = session.state().snapshot(unordered(StateQuery.CommittedOffsets.allOf("never-committed")));

            StateValue.CommittedOffsetsValue value = (StateValue.CommittedOffsetsValue) valueOf(snapshot);
            assertThat(value.offsets()).as("absent stays absent: no commit is not a commit of offset 0").isEmpty();
        }
    }

    @Test
    default void aCommittedOffsetIsReadBackAndBelongsToItsGroupAlone() {
        assumeAdvertised(COMMITTED);
        StateTraffic traffic = requireTraffic();
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            traffic.produceKeyed(session, keys(5));
            traffic.consumeAndCommit(session, "group-a", 3);

            StateValue.CommittedOffsetsValue a = (StateValue.CommittedOffsetsValue)
                    valueOf(session.state().snapshot(unordered(StateQuery.CommittedOffsets.allOf("group-a"))));
            StateValue.CommittedOffsetsValue b = (StateValue.CommittedOffsetsValue)
                    valueOf(session.state().snapshot(unordered(StateQuery.CommittedOffsets.allOf("group-b"))));
            StateValue.CommittedOffsetsValue asked = (StateValue.CommittedOffsetsValue) valueOf(session.state()
                    .snapshot(unordered(new StateQuery.CommittedOffsets("group-a", Set.of(PARTITION)))));

            assertThat(a.offsets()).containsExactlyEntriesOf(Map.of(PARTITION, 3L));
            assertThat(asked.offsets()).containsExactlyEntriesOf(Map.of(PARTITION, 3L));
            assertThat(b.offsets()).as("another group has not committed").isEmpty();
        }
    }

    @Test
    default void aLaterCommitReplacesTheEarlierOne() {
        assumeAdvertised(COMMITTED);
        StateTraffic traffic = requireTraffic();
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            traffic.produceKeyed(session, keys(5));
            traffic.consumeAndCommit(session, "g", 2);
            traffic.consumeAndCommit(session, "g", 4);

            StateValue.CommittedOffsetsValue value = (StateValue.CommittedOffsetsValue)
                    valueOf(session.state().snapshot(unordered(StateQuery.CommittedOffsets.allOf("g"))));

            assertThat(value.offsets()).containsExactlyEntriesOf(Map.of(PARTITION, 4L));
        }
    }

    // --- partition offsets ---

    @Test
    default void partitionOffsetsFollowWhatWasProduced() {
        assumeAdvertised(PARTITION_OFFSETS);
        StateTraffic traffic = requireTraffic();
        StateRequest request = unordered(new StateQuery.PartitionOffsets(Set.of(PARTITION)));
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            StateValue.PartitionOffset empty = offsetsOf(session.state().snapshot(request));
            traffic.produceKeyed(session, keys(4));
            StateValue.PartitionOffset after = offsetsOf(session.state().snapshot(request));

            assertThat(empty.logStart()).isZero();
            assertThat(empty.highWatermark()).isZero();
            assertThat(after.logStart()).isZero();
            assertThat(after.highWatermark()).as("four records were acknowledged").isEqualTo(4);
            after.lastStableOffset().ifPresent(lso -> assertThat(lso).isLessThanOrEqualTo(after.highWatermark()));
        }
    }

    @Test
    default void aPartitionThatDoesNotExistIsNotFoundNeverZeroOffsets() {
        assumeAdvertised(PARTITION_OFFSETS);
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            assertThatThrownBy(() -> session.state().snapshot(unordered(
                            new StateQuery.PartitionOffsets(Set.of(new TopicPartition("no-such-topic", 0))))))
                    .isInstanceOf(BackendError.NotFound.class);
        }
    }

    // --- the log ---

    @Test
    default void aLogReadReturnsTheRecordsInOrderWithTheirKeysAndSaysItIsComplete() {
        assumeAdvertised(LOG);
        StateTraffic traffic = requireTraffic();
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            traffic.produceKeyed(session, keys(6));

            StateValue.LogValue log = (StateValue.LogValue) valueOf(session.state()
                    .snapshot(unordered(new StateQuery.LogRead(PARTITION, 100, ReadIsolation.READ_UNCOMMITTED))));

            assertThat(keysOf(log)).containsExactly("k0", "k1", "k2", "k3", "k4", "k5");
            assertThat(log.records()).extracting(StateValue.LogRecord::offset).containsExactly(0L, 1L, 2L, 3L, 4L, 5L);
            assertThat(log.logStart()).isZero();
            assertThat(log.end()).isEqualTo(6);
            assertThat(log.complete()).isTrue();
        }
    }

    @Test
    default void aLogReadThatStopsAtItsBoundSaysItIsNotComplete() {
        assumeAdvertised(LOG);
        StateTraffic traffic = requireTraffic();
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            traffic.produceKeyed(session, keys(6));

            StateValue.LogValue log = (StateValue.LogValue) valueOf(session.state()
                    .snapshot(unordered(new StateQuery.LogRead(PARTITION, 4, ReadIsolation.READ_UNCOMMITTED))));

            assertThat(keysOf(log)).containsExactly("k0", "k1", "k2", "k3");
            assertThat(log.complete()).as("a bounded read is never a complete one").isFalse();
        }
    }

    @Test
    default void aLogReadOfAnEmptyPartitionIsCompleteAndEmptyNotAbsent() {
        assumeAdvertised(LOG);
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            StateValue.LogValue log = (StateValue.LogValue) valueOf(session.state()
                    .snapshot(unordered(new StateQuery.LogRead(PARTITION, 10, ReadIsolation.READ_COMMITTED))));

            assertThat(log.records()).isEmpty();
            assertThat(log.complete()).isTrue();
        }
    }

    // --- the answer is about the question, and about the session ---

    @Test
    default void anAnswerStatesItsProvenanceAndAnswersTheQuestionThatWasAsked() {
        assumeAdvertised(PARTITION_OFFSETS);
        StateQuery query = new StateQuery.PartitionOffsets(Set.of(PARTITION));
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            StateSnapshot snapshot = session.state().snapshot(unordered(query));

            assertThat(snapshot.query()).isEqualTo(query);
            assertThat(snapshot.provenance()).isNotBlank();
        }
    }

    @Test
    default void aSessionReadsOnlyItsOwnState() {
        assumeAdvertised(PARTITION_OFFSETS);
        StateTraffic traffic = requireTraffic();
        StateRequest request = unordered(new StateQuery.PartitionOffsets(Set.of(PARTITION)));
        ClusterBackend backend = createBackend();
        try (ClusterSession busy = backend.start(sampleSpec()); ClusterSession idle = backend.start(sampleSpec())) {
            traffic.produceKeyed(busy, keys(3));

            assertThat(offsetsOf(busy.state().snapshot(request)).highWatermark()).isEqualTo(3);
            assertThat(offsetsOf(idle.state().snapshot(request)).highWatermark())
                    .as("another session of the same backend has none of it").isZero();
        }
    }

    @Test
    default void aClosedSessionCannotBeReadAndSaysSo() {
        assumeAdvertised(PARTITION_OFFSETS);
        ClusterSession session = createBackend().start(sampleSpec());
        session.close();

        assertThatThrownBy(() -> session.state().snapshot(unordered(new StateQuery.PartitionOffsets(Set.of(PARTITION)))))
                .isInstanceOf(BackendError.Closed.class);
    }

    // --- the frontier and the guarantee ---

    @Test
    default void aWitnessThatStatesAtLeastTheFrontierReflectsEveryEventRecordedBeforeItWasAsked() {
        assumeAdvertised(AT_LEAST);
        assumeAdvertised(PARTITION_OFFSETS);
        StateTraffic traffic = requireTraffic();
        StateRequest request = new StateRequest(new StateQuery.PartitionOffsets(Set.of(PARTITION)), ConsistencyGuarantee.AT_LEAST_FRONTIER);
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            traffic.produceKeyed(session, keys(3));
            long recorded = traffic.lastRecordedSequence(session);
            StateSnapshot first = session.state().snapshot(request);
            traffic.produceKeyed(session, keys(2));
            long recordedLater = traffic.lastRecordedSequence(session);
            StateSnapshot second = session.state().snapshot(request);

            assertThat(first.guarantee().satisfies(ConsistencyGuarantee.AT_LEAST_FRONTIER)).isTrue();
            assertThat(first.frontier()).as("a guarantee comes with the frontier it is about").isPresent();
            assertThat(first.frontier().getAsLong())
                    .as("it reflects every event recorded before the read, here %d", recorded)
                    .isGreaterThanOrEqualTo(recorded);
            assertThat(offsetsOf(first).highWatermark()).isGreaterThanOrEqualTo(3);
            assertThat(second.frontier().getAsLong()).isGreaterThanOrEqualTo(recordedLater);
            assertThat(second.frontier().getAsLong()).as("frontiers never go back").isGreaterThanOrEqualTo(first.frontier().getAsLong());
            assertThat(offsetsOf(second).highWatermark()).as("the later witness reflects the later records").isGreaterThanOrEqualTo(5);
        }
    }

    @Test
    default void aWitnessAskedForNoOrderingMayCarryNoFrontierButNeverAGuaranteeWithoutOne() {
        assumeAdvertised(PARTITION_OFFSETS);
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            StateSnapshot snapshot = session.state().snapshot(unordered(new StateQuery.PartitionOffsets(Set.of(PARTITION))));

            if (snapshot.frontier().isEmpty()) {
                assertThat(snapshot.guarantee()).as("not stated is not defaulted into an ordering")
                        .isEqualTo(ConsistencyGuarantee.UNORDERED);
            }
        }
    }
}
