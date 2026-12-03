// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * The state oracles (D7-13 the state invariant oracle, D7-15 the group recovery oracle): truth tables over witnesses.
 * Each decides only what the witnesses show and, where the claim needs the witnesses placed against each other, only
 * when they carry a frontier that places them: otherwise it cannot decide and says so (the run is Invalid), it never
 * guesses an order.
 */
class StateOraclesTest {

    private static final TopicPartition T0 = new TopicPartition("t", 0);
    private static final TopicPartition T1 = new TopicPartition("t", 1);

    private static StateSnapshot offsets(long logStart, long end, OptionalLong frontier) {
        return new StateSnapshot(new StateQuery.PartitionOffsets(Set.of(T0)),
                new StateAnswer.Present(new StateValue.PartitionOffsetsValue(
                        Map.of(T0, new StateValue.PartitionOffset(logStart, end, OptionalLong.empty())))),
                frontier, frontier.isPresent() ? ConsistencyGuarantee.AT_LEAST_FRONTIER : ConsistencyGuarantee.UNORDERED, "test");
    }

    private static StateSnapshot committed(Map<TopicPartition, Long> offsets, OptionalLong frontier) {
        return new StateSnapshot(new StateQuery.CommittedOffsets("g", Set.of()),
                new StateAnswer.Present(new StateValue.CommittedOffsetsValue(offsets)),
                frontier, frontier.isPresent() ? ConsistencyGuarantee.AT_LEAST_FRONTIER : ConsistencyGuarantee.UNORDERED, "test");
    }

    private static Evidence evidence(Map<String, StateSnapshot> witnesses) {
        return new Evidence(List.of(), witnesses, Optional.empty());
    }

    private static AssertionResult run(StateInvariantOracle oracle, Map<String, StateSnapshot> witnesses) {
        return oracle.evaluate(evidence(witnesses));
    }

    private static StateSnapshot topology(String id, long frontier) {
        return new StateSnapshot(new StateQuery.Topology(Set.of("t"),Set.of()),
                new StateAnswer.Present(new StateValue.TopologyValue(List.of(0), List.of(new StateValue.TopicTopology("t",true,id,1,List.of(new StateValue.PartitionLeader(0,0,java.util.OptionalInt.empty())))),List.of())),
                OptionalLong.of(frontier),ConsistencyGuarantee.AT_LEAST_FRONTIER,"test");
    }

    @Test void topicIdentityRequiresTheSameIncarnationAndOrderedWitnesses() {
        var invariant=oracle(new StateInvariant.TopicIdentityUnchanged("before","after","t"));
        var before=topology("one",1);
        assertThat(run(invariant,Map.of("before",before,"after",topology("one",2))).passed()).isTrue();
        assertThat(run(invariant,Map.of("before",before,"after",topology("two",2))).passed()).isFalse();
        assertThatThrownBy(()->run(invariant,Map.of("before",topology("one",3),"after",before))).isInstanceOf(AssertionEvidenceException.class);
        assertThatThrownBy(()->run(invariant,Map.of("before",before))).isInstanceOf(AssertionEvidenceException.class);
    }

    // --- D7-13: counts and offsets ---

    @Test
    void anEndOffsetInvariantComparesTheHighWatermarkTheWitnessShows() {
        Map<String, StateSnapshot> witnesses = Map.of("end", offsets(0, 10, OptionalLong.empty()));

        assertThat(run(oracle(new StateInvariant.EndOffset("end", T0, Comparison.EXACTLY, 10)), witnesses).passed()).isTrue();
        assertThat(run(oracle(new StateInvariant.EndOffset("end", T0, Comparison.AT_LEAST, 11)), witnesses).passed()).isFalse();
        assertThat(run(oracle(new StateInvariant.EndOffset("end", T0, Comparison.AT_MOST, 10)), witnesses).passed()).isTrue();
        AssertionResult failed = run(oracle(new StateInvariant.EndOffset("end", T0, Comparison.EXACTLY, 9)), witnesses);
        assertThat(failed.passed()).isFalse();
        assertThat(failed.detail()).contains("t-0").contains("10").contains("9");
    }

    @Test
    void aPartitionTheWitnessDoesNotCoverIsNotDecidedByAnother() {
        Map<String, StateSnapshot> witnesses = Map.of("end", offsets(0, 10, OptionalLong.empty()));

        assertThatThrownBy(() -> run(oracle(new StateInvariant.EndOffset("end", T1, Comparison.EXACTLY, 10)), witnesses))
                .isInstanceOf(AssertionEvidenceException.class).hasMessageContaining("t-1");
    }

    @Test
    void aCommittedOffsetIsComparedWhenThereIsOneAndAnAbsentCommitIsAFactNotAZero() {
        Map<String, StateSnapshot> witnesses = Map.of("commits", committed(Map.of(T0, 5L), OptionalLong.empty()));

        assertThat(run(oracle(new StateInvariant.CommittedOffset("commits", T0, Comparison.EXACTLY, 5)), witnesses).passed()).isTrue();
        assertThat(run(oracle(new StateInvariant.CommittedOffset("commits", T0, Comparison.AT_LEAST, 6)), witnesses).passed()).isFalse();
        AssertionResult none = run(oracle(new StateInvariant.CommittedOffset("commits", T1, Comparison.AT_LEAST, 0)), witnesses);
        assertThat(none.passed()).as("no commit is not a commit of zero").isFalse();
        assertThat(none.detail()).contains("no commit");
        assertThat(run(oracle(new StateInvariant.CommittedAbsent("commits", T1)), witnesses).passed()).isTrue();
        assertThat(run(oracle(new StateInvariant.CommittedAbsent("commits", T0)), witnesses).passed()).isFalse();
    }

    // --- D7-13: transitions need the witnesses placed against each other ---

    @Test
    void aCommitIsNeverBeyondTheEndWhenTheEndWasReadAtOrAfterTheCommit() {
        Map<String, StateSnapshot> ok = Map.of("commits", committed(Map.of(T0, 5L), OptionalLong.of(3)), "end", offsets(0, 7, OptionalLong.of(4)));
        Map<String, StateSnapshot> beyond = Map.of("commits", committed(Map.of(T0, 9L), OptionalLong.of(3)), "end", offsets(0, 7, OptionalLong.of(4)));
        StateInvariantOracle oracle = oracle(new StateInvariant.CommittedNotBeyondEnd("commits", "end", T0));

        assertThat(run(oracle, ok).passed()).isTrue();
        AssertionResult failed = run(oracle, beyond);
        assertThat(failed.passed()).isFalse();
        assertThat(failed.detail()).contains("9").contains("7");
    }

    @Test
    void aTransitionBetweenWitnessesThatCannotBePlacedAgainstEachOtherCannotBeDecided() {
        StateInvariantOracle oracle = oracle(new StateInvariant.CommittedNotBeyondEnd("commits", "end", T0));

        // No frontier on one of them: the commit may have been read after the end, so "beyond" would prove nothing.
        assertThatThrownBy(() -> run(oracle, Map.of("commits", committed(Map.of(T0, 9L), OptionalLong.empty()), "end", offsets(0, 7, OptionalLong.of(4)))))
                .isInstanceOf(AssertionEvidenceException.class).hasMessageContaining("frontier");
        // The end was read BEFORE the commit: a later commit may legitimately be beyond it.
        assertThatThrownBy(() -> run(oracle, Map.of("commits", committed(Map.of(T0, 9L), OptionalLong.of(8)), "end", offsets(0, 7, OptionalLong.of(4)))))
                .isInstanceOf(AssertionEvidenceException.class).hasMessageContaining("before");
    }

    @Test
    void theHighWatermarkAndTheLogStartNeverRegressBetweenTwoOrderedWitnesses() {
        StateInvariantOracle oracle = oracle(new StateInvariant.OffsetsNeverRegressed("before", "after", T0));

        assertThat(run(oracle, Map.of("before", offsets(2, 5, OptionalLong.of(1)), "after", offsets(2, 9, OptionalLong.of(6)))).passed()).isTrue();
        AssertionResult shorter = run(oracle, Map.of("before", offsets(2, 9, OptionalLong.of(1)), "after", offsets(2, 5, OptionalLong.of(6))));
        assertThat(shorter.passed()).isFalse();
        assertThat(shorter.detail()).contains("high watermark");
        AssertionResult startMoved = run(oracle, Map.of("before", offsets(4, 9, OptionalLong.of(1)), "after", offsets(2, 9, OptionalLong.of(6))));
        assertThat(startMoved.passed()).isFalse();
        assertThat(startMoved.detail()).contains("log start");
        assertThatThrownBy(() -> run(oracle, Map.of("before", offsets(2, 9, OptionalLong.of(6)), "after", offsets(2, 5, OptionalLong.of(1)))))
                .as("the 'after' witness was read before the 'before' one: no regression can be shown").isInstanceOf(AssertionEvidenceException.class);
    }

    @Test
    void theOracleDeclaresEveryWitnessItReadsWithTheOrderingItNeeds() {
        StateInvariantOracle oracle = new StateInvariantOracle("invariants", List.of(
                new StateInvariant.EndOffset("end", T0, Comparison.AT_LEAST, 1),
                new StateInvariant.CommittedNotBeyondEnd("commits", "end", T0)));

        assertThat(oracle.witnesses()).extracting(EvidenceAssertion.WitnessRequirement::name).containsExactlyInAnyOrder("end", "commits");
        assertThat(oracle.witnesses()).filteredOn(w -> w.name().equals("end")).singleElement()
                .satisfies(w -> assertThat(w.minimum()).as("the strongest ordering any invariant asks of it").isEqualTo(ConsistencyGuarantee.AT_LEAST_FRONTIER));
        assertThat(oracle.requires()).extracting(r -> r.id().value()).contains("state.inspection", "state.read.partition-offsets", "state.read.committed-offsets");
        assertThatThrownBy(() -> new StateInvariantOracle("none", List.of())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new StateInvariantOracle("clash", List.of(
                new StateInvariant.EndOffset("w", T0, Comparison.AT_LEAST, 1), new StateInvariant.CommittedAbsent("w", T0))))
                .as("one name cannot be two kinds of witness").isInstanceOf(IllegalArgumentException.class);
    }

    private static StateInvariantOracle oracle(StateInvariant... invariants) {
        return new StateInvariantOracle("invariants", List.of(invariants));
    }

    // --- D7-15: a group recovered ---

    private static StateSnapshot group(boolean exists, String state, long epoch, List<StateValue.GroupMemberState> members, OptionalLong frontier) {
        return new StateSnapshot(new StateQuery.GroupState("g"),
                new StateAnswer.Present(new StateValue.GroupStateValue("g", exists, exists ? state : "", exists ? epoch : 0, exists ? members : List.of())),
                frontier, frontier.isPresent() ? ConsistencyGuarantee.AT_LEAST_FRONTIER : ConsistencyGuarantee.UNORDERED, "test");
    }

    private static StateValue.GroupMemberState member(String id, TopicPartition... assigned) {
        Map<String, Set<Integer>> assignment = new java.util.HashMap<>();
        for (TopicPartition tp : assigned) {
            assignment.computeIfAbsent(tp.topic(), k -> new java.util.HashSet<>()).add(tp.partition());
        }
        return new StateValue.GroupMemberState(id, Optional.empty(), assignment);
    }

    @Test
    void aGroupRecoveredWhenItIsStableEveryPartitionIsAssignedToExactlyOneMemberAndItHasEnoughMembers() {
        GroupRecoveryOracle oracle = new GroupRecoveryOracle("after", Optional.empty(), Set.of(T0, T1), 2);

        assertThat(run(oracle, "after", group(true, "Stable", 3, List.of(member("a", T0), member("b", T1)), OptionalLong.empty())).passed()).isTrue();
        assertThat(run(oracle, "after", group(true, "PreparingRebalance", 3, List.of(member("a", T0), member("b", T1)), OptionalLong.empty()))
                .detail()).contains("PreparingRebalance");
        assertThat(run(oracle, "after", group(true, "Stable", 3, List.of(member("a", T0, T1)), OptionalLong.empty())).detail())
                .as("one member is fewer than the two required").contains("1 member");
        assertThat(run(oracle, "after", group(true, "Stable", 3, List.of(member("a", T0), member("b", T0)), OptionalLong.empty())).detail())
                .as("a partition assigned twice and another to nobody").contains("t-0").contains("t-1");
        AssertionResult absent = run(oracle, "after", group(false, "", 0, List.of(), OptionalLong.empty()));
        assertThat(absent.passed()).as("a group that does not exist has not recovered").isFalse();
        assertThat(absent.detail()).contains("does not exist");
    }

    @Test
    void recoveryThatMustHaveAdvancedTheEpochNeedsTheTwoWitnessesPlacedAndFailsWhenTheEpochDidNot() {
        GroupRecoveryOracle oracle = new GroupRecoveryOracle("after", Optional.of("before"), Set.of(T0), 1);
        StateSnapshot before = group(true, "Stable", 3, List.of(member("a", T0)), OptionalLong.of(2));

        assertThat(run(oracle, Map.of("before", before, "after", group(true, "Stable", 4, List.of(member("b", T0)), OptionalLong.of(9)))).passed()).isTrue();
        AssertionResult same = run(oracle, Map.of("before", before, "after", group(true, "Stable", 3, List.of(member("a", T0)), OptionalLong.of(9))));
        assertThat(same.passed()).as("no rebalance happened, so the group did not recover from anything").isFalse();
        assertThat(same.detail()).contains("epoch");
        assertThatThrownBy(() -> run(oracle, Map.of("before", group(true, "Stable", 3, List.of(member("a", T0)), OptionalLong.empty()),
                "after", group(true, "Stable", 4, List.of(member("a", T0)), OptionalLong.of(9)))))
                .isInstanceOf(AssertionEvidenceException.class).hasMessageContaining("frontier");
        assertThat(oracle.witnesses()).extracting(EvidenceAssertion.WitnessRequirement::minimum)
                .containsOnly(ConsistencyGuarantee.AT_LEAST_FRONTIER);
        assertThat(oracle.requires()).extracting(r -> r.id().value()).contains("state.read.group-state", "state.guarantee.at-least-frontier");
    }

    @Test
    void recoveryCannotCompareUnrelatedGroupsOrDifferentKnownProtocols() {
        GroupRecoveryOracle oracle = new GroupRecoveryOracle("after", Optional.of("before"), Set.of(T0), 1);
        StateSnapshot after = groupState("g", true, 4, Optional.of("classic"), List.of(member("a", T0)), 9);
        assertThat(run(oracle, Map.of("before", groupState("g", true, 3, Optional.of("classic"), List.of(member("a", T0)), 2),
                "after", after)).passed()).isTrue();
        for (StateSnapshot before : List.of(
                groupState("other", true, 3, Optional.of("classic"), List.of(member("a", T0)), 2),
                groupState("g", false, 0, Optional.empty(), List.of(), 2))) {
            assertThatThrownBy(() -> run(oracle, Map.of("before", before, "after", after)))
                    .isInstanceOf(AssertionEvidenceException.class).hasMessageContaining("same group");
        }
        assertThatThrownBy(() -> run(oracle, Map.of("before",
                groupState("g", true, 3, Optional.of("consumer"), List.of(member("a", T0)), 2), "after", after)))
                .isInstanceOf(AssertionEvidenceException.class).hasMessageContaining("protocols");
    }

    @Test
    void duplicateMemberIdentityCannotSatisfyMinimumMembership() {
        GroupRecoveryOracle oracle = new GroupRecoveryOracle("after", Optional.empty(), Set.of(T0, T1), 2);
        StateSnapshot duplicate = group(true, "Stable", 3, List.of(member("a", T0), member("a", T1)), OptionalLong.empty());
        assertThatThrownBy(() -> run(oracle, "after", duplicate))
                .isInstanceOf(AssertionEvidenceException.class).hasMessageContaining("duplicate member identity");
    }

    private static StateSnapshot groupState(String id, boolean exists, long epoch, Optional<String> protocol,
            List<StateValue.GroupMemberState> members, long frontier) {
        return new StateSnapshot(new StateQuery.GroupState(id),
                new StateAnswer.Present(new StateValue.GroupStateValue(id, exists, exists ? "Stable" : "", epoch, members, protocol)),
                OptionalLong.of(frontier), ConsistencyGuarantee.AT_LEAST_FRONTIER, "test");
    }

    private static AssertionResult run(GroupRecoveryOracle oracle, String name, StateSnapshot snapshot) {
        return run(oracle, Map.of(name, snapshot));
    }

    private static AssertionResult run(GroupRecoveryOracle oracle, Map<String, StateSnapshot> witnesses) {
        return oracle.evaluate(evidence(witnesses));
    }
    @Test void topicLayoutRequiresExplicitAbsenceOrEveryExpectedPartition() {
        var absent = new StateValue.TopicTopology("t", false, "", 0, List.of());
        var expanded = new StateValue.TopicTopology("t", true, "id", 1, List.of(
                new StateValue.PartitionLeader(0,0,java.util.OptionalInt.empty()),new StateValue.PartitionLeader(1,0,java.util.OptionalInt.empty()),new StateValue.PartitionLeader(2,0,java.util.OptionalInt.empty())));
        var query=new StateQuery.Topology(Set.of("t"),Set.of());
        var a=new StateSnapshot(query,new StateAnswer.Present(new StateValue.TopologyValue(List.of(0),List.of(absent),List.of())),OptionalLong.empty(),ConsistencyGuarantee.UNORDERED,"test");
        var b=new StateSnapshot(query,new StateAnswer.Present(new StateValue.TopologyValue(List.of(0),List.of(expanded),List.of())),OptionalLong.empty(),ConsistencyGuarantee.UNORDERED,"test");
        var missing=new StateInvariant.TopicLayout("topology","t",java.util.OptionalInt.empty());
        var three=new StateInvariant.TopicLayout("topology","t",java.util.OptionalInt.of(3));
        assertThat(run(oracle(missing),Map.of("topology",a)).passed()).isTrue();
        assertThat(run(oracle(missing),Map.of("topology",b)).passed()).isFalse();
        assertThat(run(oracle(three),Map.of("topology",b)).passed()).isTrue();
        assertThat(run(oracle(three),Map.of("topology",a)).passed()).isFalse();
        assertThatThrownBy(()->run(oracle(new StateInvariant.TopicLayout("topology","other",java.util.OptionalInt.empty())),Map.of("topology",a))).isInstanceOf(AssertionEvidenceException.class);
    }
}
