// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariant.MembershipRelation;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariant.TransactionResolution;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionId;
import studio.goodlabs.kafka.kestrel.domain.event.EventId;
import studio.goodlabs.kafka.kestrel.domain.event.GroupMember;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKind;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;
import org.junit.jupiter.api.Tag;

/**
 * The generic state invariants that state a coordinator placement, a coordinator movement, a resolved transaction and the members of a group (#525,
 * S18, S19; algebra F8). In S18 each was proved to give the verdict of the specialised oracle it generalises on the same evidence (passed, failed, and
 * undecidable, which ends the run {@code Invalid}) and to need the same witnesses and backend capabilities; S19 retired those oracles, so the
 * verdicts the oracles gave are the expectations here, and the witnesses and capabilities every catalogue revision declared are held equal to the
 * recorded ones by {@code OracleConsolidationTest}.
 */
@Tag("slice:S18")
class StateInvariantFactsTest {

    private static final String PASSED = "PASSED";
    private static final String FAILED = "FAILED";
    private static final String INVALID = "INVALID";

    private static String verdict(EvidenceAssertion assertion, Evidence evidence) {
        try {
            return assertion.evaluate(evidence).passed() ? PASSED : FAILED;
        } catch (AssertionEvidenceException cannotDecide) {
            return INVALID;
        }
    }

    /** The invariant gives the verdict the specialised oracle it replaced gave on the same evidence. */
    private static void same(StateInvariant invariant, Evidence evidence, String expected) {
        assertThat(verdict(new StateInvariantOracle("generic", List.of(invariant)), evidence)).isEqualTo(expected);
    }

    private static void needs(StateInvariant invariant, List<String> witnesses) {
        assertThat(new StateInvariantOracle("generic", List.of(invariant)).witnesses()).extracting(EvidenceAssertion.WitnessRequirement::name).isEqualTo(witnesses);
    }

    // ---- evidence ----

    private static StateSnapshot topology(long frontier, Map<String, Integer> groups, Map<String, Integer> transactions) {
        var query = new StateQuery.Topology(Set.of(), groups.keySet(), transactions.keySet());
        var value = new StateValue.TopologyValue(List.of(0, 1),
                List.<StateValue.TopicTopology>of(),
                groups.entrySet().stream().map(e -> new StateValue.GroupCoordinator(e.getKey(), e.getValue())).toList(),
                transactions.entrySet().stream().map(e -> new StateValue.TransactionCoordinator(e.getKey(), e.getValue())).toList());
        return new StateSnapshot(query, new StateAnswer.Present(value), OptionalLong.of(frontier), ConsistencyGuarantee.AT_LEAST_FRONTIER, "test");
    }

    private static Evidence of(Map<String, StateSnapshot> witnesses) {
        return new Evidence(List.of(), witnesses, Optional.empty());
    }

    private static StateSnapshot transaction(String id, String state, OptionalLong start, List<TopicPartition> partitions, boolean exists) {
        var value = exists
                ? new StateValue.TransactionStateValue(id, true, state, 7, 0, 60_000, start, partitions)
                : new StateValue.TransactionStateValue(id, false, "", 0, 0, 0, OptionalLong.empty(), List.of());
        return new StateSnapshot(new StateQuery.TransactionState(id), new StateAnswer.Present(value), OptionalLong.empty(), ConsistencyGuarantee.UNORDERED, "test");
    }

    private static StateSnapshot group(String name, long frontier, String state, String... members) {
        var shown = java.util.Arrays.stream(members).map(m -> new StateValue.GroupMemberState(m, Optional.empty(), Map.of())).toList();
        return new StateSnapshot(new StateQuery.GroupState(name), new StateAnswer.Present(new StateValue.GroupStateValue(name, true, state, 1, shown, Optional.empty())),
                OptionalLong.of(frontier), ConsistencyGuarantee.AT_LEAST_FRONTIER, "test");
    }

    // ---- a group on the declared broker at both frontiers ----

    @Test
    void aGroupPlacedOnTheDeclaredBrokerAtBothFrontiersIsAFactTheCoordinatorInvariantStates() {
        var invariant = new StateInvariant.CoordinatorIs(CoordinatorKind.GROUP, "g", 1, List.of("before", "after"));
        needs(invariant, List.of("before", "after"));

        same(invariant, of(Map.of("before", topology(1, Map.of("g", 1), Map.of()), "after", topology(2, Map.of("g", 1), Map.of()))), PASSED);
        // positive and negative: the group moved off the declared broker at the second frontier
        same(invariant, of(Map.of("before", topology(1, Map.of("g", 1), Map.of()), "after", topology(2, Map.of("g", 0), Map.of()))), FAILED);
        same(invariant, of(Map.of("before", topology(1, Map.of("g", 0), Map.of()), "after", topology(2, Map.of("g", 1), Map.of()))), FAILED);
        // never decided without evidence: witnesses the wrong way round, and a witness that does not cover the group
        same(invariant, of(Map.of("before", topology(3, Map.of("g", 1), Map.of()), "after", topology(2, Map.of("g", 1), Map.of()))), INVALID);
        same(invariant, of(Map.of("before", topology(1, Map.of("other", 1), Map.of()), "after", topology(2, Map.of("g", 1), Map.of()))), INVALID);
    }

    // ---- a transaction coordinator at both frontiers ----

    @Test
    void aTransactionCoordinatorPlacedOnTheDeclaredBrokerAtBothFrontiersIsTheSameInvariantOverTheTransactionNamespace() {
        var invariant = new StateInvariant.CoordinatorIs(CoordinatorKind.TRANSACTION, "txn", 1, List.of("before", "after"));
        needs(invariant, List.of("before", "after"));
        assertThat(new StateInvariantOracle("n", List.of(invariant)).requires()).extracting(CapabilityRequirement::id)
                .extracting(c -> c.value()).contains("state.field.topology.transaction-coordinator");

        same(invariant, of(Map.of("before", topology(1, Map.of(), Map.of("txn", 1)), "after", topology(2, Map.of(), Map.of("txn", 1)))), PASSED);
        same(invariant, of(Map.of("before", topology(1, Map.of(), Map.of("txn", 1)), "after", topology(2, Map.of(), Map.of("txn", 0)))), FAILED);
        same(invariant, of(Map.of("before", topology(3, Map.of(), Map.of("txn", 1)), "after", topology(2, Map.of(), Map.of("txn", 1)))), INVALID);
        // a group of that name is not a transactional id: the namespaces are not interchangeable
        same(invariant, of(Map.of("before", topology(1, Map.of("txn", 1), Map.of()), "after", topology(2, Map.of("txn", 1), Map.of()))), INVALID);
    }

    // ---- a transaction coordinator changed between two witnesses ----

    @Test
    void aTransactionCoordinatorThatMovedBetweenTwoWitnessesIsACoordinatorChangedInvariant() {
        var invariant = new StateInvariant.CoordinatorChanged(CoordinatorKind.TRANSACTION, "txn", "before", "after");
        needs(invariant, List.of("before", "after"));

        same(invariant, of(Map.of("before", topology(1, Map.of(), Map.of("txn", 0)), "after", topology(2, Map.of(), Map.of("txn", 1)))), PASSED);
        same(invariant, of(Map.of("before", topology(1, Map.of(), Map.of("txn", 1)), "after", topology(2, Map.of(), Map.of("txn", 1)))), FAILED);
        same(invariant, of(Map.of("before", topology(3, Map.of(), Map.of("txn", 0)), "after", topology(2, Map.of(), Map.of("txn", 1)))), INVALID);
        same(invariant, of(Map.of("before", topology(1, Map.of(), Map.of("other", 0)), "after", topology(2, Map.of(), Map.of("txn", 1)))), INVALID);
    }

    @Test
    void theSameInvariantStatesAGroupCoordinatorMoveWhichNoSpecialisedOracleDid() {
        var invariant = new StateInvariant.CoordinatorChanged(CoordinatorKind.GROUP, "g", "before", "after");
        same(invariant, of(Map.of("before", topology(1, Map.of("g", 0), Map.of()), "after", topology(2, Map.of("g", 1), Map.of()))), PASSED);
        same(invariant, of(Map.of("before", topology(1, Map.of("g", 0), Map.of()), "after", topology(2, Map.of("g", 0), Map.of()))), FAILED);
    }

    // ---- a transaction resolved as claimed ----

    private static final TopicPartition PARTITION = new TopicPartition("t", 0);

    @Test
    void anAbortedTransactionWithNoOpenStateIsATransactionResolvedAsAbortedInvariant() {
        var invariant = new StateInvariant.TransactionResolved("closed", "txn", TransactionResolution.ABORTED);
        needs(invariant, List.of("closed"));

        same(invariant, of(Map.of("closed", transaction("txn", "Empty", OptionalLong.empty(), List.of(), true))), PASSED);
        same(invariant, of(Map.of("closed", transaction("txn", "CompleteAbort", OptionalLong.empty(), List.of(), true))), PASSED);
        // positive and negative: still open, in a terminal state that is not an abort, or holding partitions or a start time
        same(invariant, of(Map.of("closed", transaction("txn", "Ongoing", OptionalLong.of(5), List.of(PARTITION), true))), FAILED);
        same(invariant, of(Map.of("closed", transaction("txn", "CompleteCommit", OptionalLong.empty(), List.of(), true))), FAILED);
        same(invariant, of(Map.of("closed", transaction("txn", "Empty", OptionalLong.empty(), List.of(PARTITION), true))), FAILED);
        // an id the cluster has no state for, or another id's state, says nothing about this one
        same(invariant, of(Map.of("closed", transaction("txn", "", OptionalLong.empty(), List.of(), false))), INVALID);
        same(invariant, of(Map.of("closed", transaction("other", "Empty", OptionalLong.empty(), List.of(), true))), INVALID);
    }

    @Test
    void theResolutionTheInvariantStatesIsTheOneItJudgesAndOnlyClosedLeavesHowItEndedOpen() {
        var committed = of(Map.of("closed", transaction("txn", "CompleteCommit", OptionalLong.empty(), List.of(), true)));
        var aborted = of(Map.of("closed", transaction("txn", "CompleteAbort", OptionalLong.empty(), List.of(), true)));
        var open = of(Map.of("closed", transaction("txn", "Ongoing", OptionalLong.of(5), List.of(PARTITION), true)));
        var closed = new StateInvariant.TransactionResolved("closed", "txn", TransactionResolution.CLOSED);
        var abortedOnly = new StateInvariant.TransactionResolved("closed", "txn", TransactionResolution.ABORTED);
        var committedOnly = new StateInvariant.TransactionResolved("closed", "txn", TransactionResolution.COMMITTED);

        same(closed, committed, PASSED);
        same(closed, aborted, PASSED);
        same(closed, open, FAILED);
        same(abortedOnly, committed, FAILED);
        same(abortedOnly, aborted, PASSED);
        same(committedOnly, committed, PASSED);
        same(committedOnly, aborted, FAILED);
        same(committedOnly, open, FAILED);
        // a committed transaction that still holds a partition is not closed
        same(closed, of(Map.of("closed", transaction("txn", "CompleteCommit", OptionalLong.empty(), List.of(PARTITION), true))), FAILED);
        assertThatThrownBy(() -> new StateInvariant.TransactionResolved("closed", "txn", null)).isInstanceOf(NullPointerException.class);
    }

    // ---- the members of a group at a witness, the member count, identities, and the member the client was observed to be ----

    private static StateInvariant.GroupMembers members(int count, String previous, MembershipRelation relation, String heartbeatAfter) {
        return new StateInvariant.GroupMembers("g", "now", count, previous, relation, heartbeatAfter);
    }

    @Test
    void theMembersOfAGroupAtAWitnessAreAGroupMembersInvariant() {
        var invariant = members(2, "", MembershipRelation.ANY, "");
        needs(invariant, List.of("now"));

        same(invariant, of(Map.of("now", group("g", 5, "Stable", "a", "b"))), PASSED);
        same(invariant, of(Map.of("now", group("g", 5, "Stable", "a"))), FAILED);
        same(invariant, of(Map.of("now", group("g", 5, "PreparingRebalance", "a", "b"))), FAILED);
        // a member list that names one identity twice, or a witness of another group, cannot be counted
        same(invariant, of(Map.of("now", group("g", 5, "Stable", "a", "a"))), INVALID);
        same(invariant, of(Map.of("now", group("other", 5, "Stable", "a", "b"))), INVALID);
        // an empty group is zero members whatever state it is in
        same(members(0, "", MembershipRelation.ANY, ""), of(Map.of("now", group("g", 5, "Empty"))), PASSED);
        same(members(0, "", MembershipRelation.ANY, ""), of(Map.of("now", group("g", 5, "Stable", "a"))), FAILED);
    }

    @Test
    void theRelationOfTheMembersToAnEarlierWitnessIsKeptByTheInvariant() {
        var sameInvariant = members(1, "earlier", MembershipRelation.SAME, "");
        var disjointInvariant = members(1, "earlier", MembershipRelation.DISJOINT, "");
        needs(sameInvariant, List.of("now", "earlier"));

        var unchanged = of(Map.of("earlier", group("g", 3, "Stable", "a"), "now", group("g", 5, "Stable", "a")));
        var replaced = of(Map.of("earlier", group("g", 3, "Stable", "a"), "now", group("g", 5, "Stable", "b")));
        same(sameInvariant, unchanged, PASSED);
        same(sameInvariant, replaced, FAILED);
        same(disjointInvariant, replaced, PASSED);
        same(disjointInvariant, unchanged, FAILED);
        // the earlier witness was read after this one: no transition is shown
        same(sameInvariant, of(Map.of("earlier", group("g", 9, "Stable", "a"), "now", group("g", 5, "Stable", "a"))), INVALID);
    }

    private static ScenarioEvent.RequestObserved heartbeat(long sequence, int api, String member) {
        return new ScenarioEvent.RequestObserved(new EventId("e" + sequence), sequence, Instant.EPOCH, new RequestId("r" + sequence), KafkaApiKey.of(api), (short) 4, 0, List.of(),
                false, Optional.empty(), Optional.empty(), Optional.of(new GroupMember("g", Optional.ofNullable(member), Optional.empty(), OptionalInt.of(1))),
                OptionalInt.empty(), false, Optional.of(new ConnectionId("c")), OptionalInt.empty(), Optional.empty());
    }

    @Test
    void theSoleMemberBeingTheOneTheClientWasObservedToBeIsKeptByTheInvariantAndNeedsTheGroupMemberObservation() {
        var invariant = members(1, "", MembershipRelation.ANY, "start");
        needs(invariant, List.of("now", "start"));
        assertThat(new StateInvariantOracle("n", List.of(invariant)).requires()).hasSizeGreaterThan(3);

        var witnesses = Map.of("start", topology(3, Map.of("g", 0), Map.of()), "now", group("g", 9, "Stable", "m1"));
        Evidence observedAsM1 = new Evidence(List.of(heartbeat(4, 12, "m2"), heartbeat(5, 14, "m1")), witnesses, Optional.empty());
        same(invariant, observedAsM1, PASSED);
        // the last heartbeat or sync in the window was another member's: the sole member is not the one the client was
        Evidence observedAsM2 = new Evidence(List.of(heartbeat(4, 14, "m1"), heartbeat(5, 12, "m2")), witnesses, Optional.empty());
        same(invariant, observedAsM2, FAILED);
        // a heartbeat before the window or after it is not evidence for it; with none in it nothing is shown
        Evidence outside = new Evidence(List.of(heartbeat(2, 12, "m1"), heartbeat(10, 12, "m1")), witnesses, Optional.empty());
        same(invariant, outside, FAILED);
        // the request carries no member identity: the claim cannot be decided
        Evidence anonymous = new Evidence(List.of(heartbeat(5, 12, null)), witnesses, Optional.empty());
        same(invariant, anonymous, INVALID);
        // the window runs backwards
        Evidence backwards = new Evidence(List.of(heartbeat(5, 12, "m1")), Map.of("start", topology(30, Map.of("g", 0), Map.of()), "now", group("g", 9, "Stable", "m1")), Optional.empty());
        same(invariant, backwards, INVALID);
    }

    // ---- the mechanism, not the oracles ----

    @Test
    void invariantsOfDifferentKindsComposeInOneOracleAndEveryViolationIsReported() {
        var oracle = new StateInvariantOracle("placement and closure", List.of(
                new StateInvariant.CoordinatorIs(CoordinatorKind.GROUP, "g", 1, List.of("before", "after")),
                new StateInvariant.TransactionResolved("closed", "txn", TransactionResolution.ABORTED)));
        var evidence = of(Map.of("before", topology(1, Map.of("g", 0), Map.of()), "after", topology(2, Map.of("g", 0), Map.of()),
                "closed", transaction("txn", "Ongoing", OptionalLong.of(5), List.of(new TopicPartition("t", 0)), true)));
        var result = oracle.evaluate(evidence);
        assertThat(result.passed()).isFalse();
        assertThat(result.detail()).contains("2 invariant(s) violated").contains("group g").contains("transaction txn");
        assertThat(oracle.witnesses()).extracting(EvidenceAssertion.WitnessRequirement::name).containsExactly("before", "after", "closed");
    }

    @Test
    void anInvariantThatNamesNothingItCouldReadIsRefusedWhenItIsBuilt() {
        assertThatThrownBy(() -> new StateInvariant.CoordinatorIs(CoordinatorKind.GROUP, "g", 1, List.of())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new StateInvariant.CoordinatorIs(CoordinatorKind.GROUP, "g", 1, List.of("a", "a"))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new StateInvariant.CoordinatorIs(CoordinatorKind.GROUP, "g", -1, List.of("a"))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new StateInvariant.CoordinatorChanged(CoordinatorKind.GROUP, "g", "a", "a")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new StateInvariant.TransactionResolved("", "txn", TransactionResolution.ABORTED)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> members(1, "", MembershipRelation.SAME, "")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> members(2, "", MembershipRelation.ANY, "start")).isInstanceOf(IllegalArgumentException.class);
    }
}
