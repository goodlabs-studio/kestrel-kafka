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

/**
 * Generic state invariants against the specialised oracles they generalise (#525, S18, algebra F8): for each fact carried by
 * {@code CoordinatorMovedOracle}, {@code CoordinatorPlacementOracle}, {@code TransactionPlacementOracle}, {@code TransactionClosedOracle} and
 * {@code GroupMembershipOracle} the same evidence is judged by the oracle and by a {@link StateInvariantOracle} over the equivalent invariant,
 * and the two must agree on all three verdicts (passed, failed, and undecidable, which ends the run {@code Invalid}) and on what they need of the
 * evidence and of the backend. The oracles are unchanged and stay in the catalogue: nothing here consolidates them (S19 does, against these fixtures).
 */
class StateInvariantEquivalenceTest {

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

    /** The oracle and its generic equivalent give the same verdict on the evidence, and that verdict is the expected one. */
    private static void same(EvidenceAssertion oracle, StateInvariant invariant, Evidence evidence, String expected) {
        var generic = new StateInvariantOracle(oracle.name(), List.of(invariant));
        assertThat(verdict(oracle, evidence)).as("the specialised oracle").isEqualTo(expected);
        assertThat(verdict(generic, evidence)).as("the generic invariant").isEqualTo(expected);
    }

    /** The two need the same witnesses, ordered the same way, and the same capabilities of the backend. */
    private static void needTheSame(EvidenceAssertion oracle, StateInvariant invariant) {
        var generic = new StateInvariantOracle(oracle.name(), List.of(invariant));
        assertThat(generic.witnesses()).isEqualTo(oracle.witnesses());
        Set<CapabilityRequirement> specialised = oracle.requires();
        assertThat(generic.requires()).isEqualTo(specialised);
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

    // ---- CoordinatorPlacementOracle: a group on the declared broker at both frontiers ----

    @Test
    void aGroupPlacedOnTheDeclaredBrokerAtBothFrontiersIsAFactTheCoordinatorInvariantStates() {
        var oracle = new CoordinatorPlacementOracle("g", 1, "before", "after");
        var invariant = new StateInvariant.CoordinatorIs(CoordinatorKind.GROUP, "g", 1, List.of("before", "after"));
        needTheSame(oracle, invariant);

        same(oracle, invariant, of(Map.of("before", topology(1, Map.of("g", 1), Map.of()), "after", topology(2, Map.of("g", 1), Map.of()))), PASSED);
        // positive and negative: the group moved off the declared broker at the second frontier
        same(oracle, invariant, of(Map.of("before", topology(1, Map.of("g", 1), Map.of()), "after", topology(2, Map.of("g", 0), Map.of()))), FAILED);
        same(oracle, invariant, of(Map.of("before", topology(1, Map.of("g", 0), Map.of()), "after", topology(2, Map.of("g", 1), Map.of()))), FAILED);
        // never decided without evidence: witnesses the wrong way round, and a witness that does not cover the group
        same(oracle, invariant, of(Map.of("before", topology(3, Map.of("g", 1), Map.of()), "after", topology(2, Map.of("g", 1), Map.of()))), INVALID);
        same(oracle, invariant, of(Map.of("before", topology(1, Map.of("other", 1), Map.of()), "after", topology(2, Map.of("g", 1), Map.of()))), INVALID);
    }

    // ---- TransactionPlacementOracle: a transaction coordinator at both frontiers ----

    @Test
    void aTransactionCoordinatorPlacedOnTheDeclaredBrokerAtBothFrontiersIsTheSameInvariantOverTheTransactionNamespace() {
        var oracle = new TransactionPlacementOracle("txn", 1, "before", "after");
        var invariant = new StateInvariant.CoordinatorIs(CoordinatorKind.TRANSACTION, "txn", 1, List.of("before", "after"));
        needTheSame(oracle, invariant);
        assertThat(new StateInvariantOracle("n", List.of(invariant)).requires()).extracting(CapabilityRequirement::id)
                .extracting(c -> c.value()).contains("state.field.topology.transaction-coordinator");

        same(oracle, invariant, of(Map.of("before", topology(1, Map.of(), Map.of("txn", 1)), "after", topology(2, Map.of(), Map.of("txn", 1)))), PASSED);
        same(oracle, invariant, of(Map.of("before", topology(1, Map.of(), Map.of("txn", 1)), "after", topology(2, Map.of(), Map.of("txn", 0)))), FAILED);
        same(oracle, invariant, of(Map.of("before", topology(3, Map.of(), Map.of("txn", 1)), "after", topology(2, Map.of(), Map.of("txn", 1)))), INVALID);
        // a group of that name is not a transactional id: the namespaces are not interchangeable
        same(oracle, invariant, of(Map.of("before", topology(1, Map.of("txn", 1), Map.of()), "after", topology(2, Map.of("txn", 1), Map.of()))), INVALID);
    }

    // ---- CoordinatorMovedOracle: a transaction coordinator changed between two witnesses ----

    @Test
    void aTransactionCoordinatorThatMovedBetweenTwoWitnessesIsACoordinatorChangedInvariant() {
        var oracle = new CoordinatorMovedOracle("txn", "before", "after");
        var invariant = new StateInvariant.CoordinatorChanged(CoordinatorKind.TRANSACTION, "txn", "before", "after");
        needTheSame(oracle, invariant);

        same(oracle, invariant, of(Map.of("before", topology(1, Map.of(), Map.of("txn", 0)), "after", topology(2, Map.of(), Map.of("txn", 1)))), PASSED);
        same(oracle, invariant, of(Map.of("before", topology(1, Map.of(), Map.of("txn", 1)), "after", topology(2, Map.of(), Map.of("txn", 1)))), FAILED);
        same(oracle, invariant, of(Map.of("before", topology(3, Map.of(), Map.of("txn", 0)), "after", topology(2, Map.of(), Map.of("txn", 1)))), INVALID);
        same(oracle, invariant, of(Map.of("before", topology(1, Map.of(), Map.of("other", 0)), "after", topology(2, Map.of(), Map.of("txn", 1)))), INVALID);
    }

    @Test
    void theSameInvariantStatesAGroupCoordinatorMoveWhichNoSpecialisedOracleDoes() {
        var invariant = new StateInvariant.CoordinatorChanged(CoordinatorKind.GROUP, "g", "before", "after");
        var oracle = new StateInvariantOracle("group moved", List.of(invariant));
        assertThat(verdict(oracle, of(Map.of("before", topology(1, Map.of("g", 0), Map.of()), "after", topology(2, Map.of("g", 1), Map.of()))))).isEqualTo(PASSED);
        assertThat(verdict(oracle, of(Map.of("before", topology(1, Map.of("g", 0), Map.of()), "after", topology(2, Map.of("g", 0), Map.of()))))).isEqualTo(FAILED);
    }

    // ---- TransactionClosedOracle: an aborted transaction has no open state ----

    @Test
    void anAbortedTransactionWithNoOpenStateIsATransactionClosedInvariant() {
        var oracle = new TransactionClosedOracle("closed", "txn");
        var invariant = new StateInvariant.TransactionClosed("closed", "txn");
        needTheSame(oracle, invariant);
        var partition = new TopicPartition("t", 0);

        same(oracle, invariant, of(Map.of("closed", transaction("txn", "Empty", OptionalLong.empty(), List.of(), true))), PASSED);
        same(oracle, invariant, of(Map.of("closed", transaction("txn", "CompleteAbort", OptionalLong.empty(), List.of(), true))), PASSED);
        // positive and negative: still open, in a terminal state that is not an abort, or holding partitions or a start time
        same(oracle, invariant, of(Map.of("closed", transaction("txn", "Ongoing", OptionalLong.of(5), List.of(partition), true))), FAILED);
        same(oracle, invariant, of(Map.of("closed", transaction("txn", "CompleteCommit", OptionalLong.empty(), List.of(), true))), FAILED);
        same(oracle, invariant, of(Map.of("closed", transaction("txn", "Empty", OptionalLong.empty(), List.of(partition), true))), FAILED);
        // an id the cluster has no state for, or another id's state, says nothing about this one
        same(oracle, invariant, of(Map.of("closed", transaction("txn", "", OptionalLong.empty(), List.of(), false))), INVALID);
        same(oracle, invariant, of(Map.of("closed", transaction("other", "Empty", OptionalLong.empty(), List.of(), true))), INVALID);
    }

    // ---- GroupMembershipOracle: member count, identities, and the member the client was observed to be ----

    private static GroupMembershipOracle membership(int count, String previous, GroupMembershipOracle.Relation relation, String heartbeatAfter) {
        return new GroupMembershipOracle("g", "now", count, previous, relation, heartbeatAfter);
    }

    private static StateInvariant.GroupMembers members(int count, String previous, MembershipRelation relation, String heartbeatAfter) {
        return new StateInvariant.GroupMembers("g", "now", count, previous, relation, heartbeatAfter);
    }

    @Test
    void theMembersOfAGroupAtAWitnessAreAGroupMembersInvariant() {
        var oracle = membership(2, "", GroupMembershipOracle.Relation.ANY, "");
        var invariant = members(2, "", MembershipRelation.ANY, "");
        needTheSame(oracle, invariant);

        same(oracle, invariant, of(Map.of("now", group("g", 5, "Stable", "a", "b"))), PASSED);
        same(oracle, invariant, of(Map.of("now", group("g", 5, "Stable", "a"))), FAILED);
        same(oracle, invariant, of(Map.of("now", group("g", 5, "PreparingRebalance", "a", "b"))), FAILED);
        // a member list that names one identity twice, or a witness of another group, cannot be counted
        same(oracle, invariant, of(Map.of("now", group("g", 5, "Stable", "a", "a"))), INVALID);
        same(oracle, invariant, of(Map.of("now", group("other", 5, "Stable", "a", "b"))), INVALID);
        // an empty group is zero members whatever state it is in
        same(membership(0, "", GroupMembershipOracle.Relation.ANY, ""), members(0, "", MembershipRelation.ANY, ""), of(Map.of("now", group("g", 5, "Empty"))), PASSED);
        same(membership(0, "", GroupMembershipOracle.Relation.ANY, ""), members(0, "", MembershipRelation.ANY, ""), of(Map.of("now", group("g", 5, "Stable", "a"))), FAILED);
    }

    @Test
    void theRelationOfTheMembersToAnEarlierWitnessIsKeptByTheInvariant() {
        var same = membership(1, "earlier", GroupMembershipOracle.Relation.SAME, "");
        var sameInvariant = members(1, "earlier", MembershipRelation.SAME, "");
        needTheSame(same, sameInvariant);
        var disjoint = membership(1, "earlier", GroupMembershipOracle.Relation.DISJOINT, "");
        var disjointInvariant = members(1, "earlier", MembershipRelation.DISJOINT, "");
        needTheSame(disjoint, disjointInvariant);

        var unchanged = of(Map.of("earlier", group("g", 3, "Stable", "a"), "now", group("g", 5, "Stable", "a")));
        var replaced = of(Map.of("earlier", group("g", 3, "Stable", "a"), "now", group("g", 5, "Stable", "b")));
        same(same, sameInvariant, unchanged, PASSED);
        same(same, sameInvariant, replaced, FAILED);
        same(disjoint, disjointInvariant, replaced, PASSED);
        same(disjoint, disjointInvariant, unchanged, FAILED);
        // the earlier witness was read after this one: no transition is shown
        same(same, sameInvariant, of(Map.of("earlier", group("g", 9, "Stable", "a"), "now", group("g", 5, "Stable", "a"))), INVALID);
    }

    private static ScenarioEvent.RequestObserved heartbeat(long sequence, int api, String member) {
        return new ScenarioEvent.RequestObserved(new EventId("e" + sequence), sequence, Instant.EPOCH, new RequestId("r" + sequence), KafkaApiKey.of(api), (short) 4, 0, List.of(),
                false, Optional.empty(), Optional.empty(), Optional.of(new GroupMember("g", Optional.ofNullable(member), Optional.empty(), OptionalInt.of(1))),
                OptionalInt.empty(), false, Optional.of(new ConnectionId("c")), OptionalInt.empty(), Optional.empty());
    }

    @Test
    void theSoleMemberBeingTheOneTheClientWasObservedToBeIsKeptByTheInvariantAndNeedsTheGroupMemberObservation() {
        var oracle = membership(1, "", GroupMembershipOracle.Relation.ANY, "start");
        var invariant = members(1, "", MembershipRelation.ANY, "start");
        needTheSame(oracle, invariant);
        assertThat(new StateInvariantOracle("n", List.of(invariant)).requires()).isEqualTo(oracle.requires()).hasSizeGreaterThan(3);

        var witnesses = Map.of("start", topology(3, Map.of("g", 0), Map.of()), "now", group("g", 9, "Stable", "m1"));
        Evidence observedAsM1 = new Evidence(List.of(heartbeat(4, 12, "m2"), heartbeat(5, 14, "m1")), witnesses, Optional.empty());
        same(oracle, invariant, observedAsM1, PASSED);
        // the last heartbeat or sync in the window was another member's: the sole member is not the one the client was
        Evidence observedAsM2 = new Evidence(List.of(heartbeat(4, 14, "m1"), heartbeat(5, 12, "m2")), witnesses, Optional.empty());
        same(oracle, invariant, observedAsM2, FAILED);
        // a heartbeat before the window or after it is not evidence for it; with none in it nothing is shown
        Evidence outside = new Evidence(List.of(heartbeat(2, 12, "m1"), heartbeat(10, 12, "m1")), witnesses, Optional.empty());
        same(oracle, invariant, outside, FAILED);
        // the request carries no member identity: the claim cannot be decided
        Evidence anonymous = new Evidence(List.of(heartbeat(5, 12, null)), witnesses, Optional.empty());
        same(oracle, invariant, anonymous, INVALID);
        // the window runs backwards
        Evidence backwards = new Evidence(List.of(heartbeat(5, 12, "m1")), Map.of("start", topology(30, Map.of("g", 0), Map.of()), "now", group("g", 9, "Stable", "m1")), Optional.empty());
        same(oracle, invariant, backwards, INVALID);
    }

    // ---- the mechanism, not the oracles ----

    @Test
    void invariantsOfDifferentKindsComposeInOneOracleAndEveryViolationIsReported() {
        var oracle = new StateInvariantOracle("placement and closure", List.of(
                new StateInvariant.CoordinatorIs(CoordinatorKind.GROUP, "g", 1, List.of("before", "after")),
                new StateInvariant.TransactionClosed("closed", "txn")));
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
        assertThatThrownBy(() -> new StateInvariant.TransactionClosed("", "txn")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> members(1, "", MembershipRelation.SAME, "")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> members(2, "", MembershipRelation.ANY, "start")).isInstanceOf(IllegalArgumentException.class);
    }
}
