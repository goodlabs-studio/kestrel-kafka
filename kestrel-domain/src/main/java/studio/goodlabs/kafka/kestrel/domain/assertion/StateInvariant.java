// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKind;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * One invariant a {@link StateInvariantOracle} checks over witnesses (D7-13): a closed set, each reading the witnesses it
 * names and nothing else. A witness is a read of state; an invariant says what it must show, and it decides only on what
 * is shown. An invariant that compares two witnesses (a transition) needs them placed against each other, which only a
 * frontier does: without one, or when the order is the wrong way round, it cannot decide ({@link AssertionEvidenceException}),
 * because "the later witness is smaller" is a regression only if it really was later.
 */
public sealed interface StateInvariant {

    /** The witnesses this invariant reads, with the weakest ordering it needs of each. */
    List<EvidenceAssertion.WitnessRequirement> requirements();

    /** What the invariant needs of the backend beyond reading its witnesses; the oracle adds these to the capabilities of its witnesses. */
    default Set<CapabilityRequirement> capabilities() {
        return Set.of();
    }

    /** Why the evidence violates the invariant, or empty if it holds. Throws {@link AssertionEvidenceException} if it cannot decide. */
    Optional<String> violation(Evidence evidence);

    /** Exact topic existence/partition count from independent backend topology. Missing evidence is not absence. */
    record TopicLayout(String witness,String topic,java.util.OptionalInt partitions) implements StateInvariant {
        public TopicLayout { Objects.requireNonNull(witness); Objects.requireNonNull(topic); Objects.requireNonNull(partitions); if(topic.isBlank() || (partitions.isPresent() && partitions.getAsInt()<1)) throw new IllegalArgumentException("invalid topic layout"); }
        @Override public List<EvidenceAssertion.WitnessRequirement> requirements() { return List.of(EvidenceAssertion.WitnessRequirement.unordered(witness,"topology")); }
        @Override public Optional<String> violation(Evidence evidence) {
            var topology=(StateValue.TopologyValue)present(evidence.witness(witness));
            var t=topology.topics().stream().filter(x->x.topic().equals(topic)).findFirst().orElseThrow(()->new AssertionEvidenceException("witness does not cover "+topic));
            if(partitions.isEmpty()) return t.exists()?Optional.of("topic still exists: "+topic):Optional.empty();
            return t.exists() && t.partitions().stream().map(StateValue.PartitionLeader::partition).collect(java.util.stream.Collectors.toSet()).equals(java.util.stream.IntStream.range(0,partitions.getAsInt()).boxed().collect(java.util.stream.Collectors.toSet())) && t.partitions().size()==partitions.getAsInt()?Optional.empty():Optional.of("unexpected topic layout: "+t);
        }
    }
    /** The same existing topic incarnation at two ordered independent frontiers. */
    record TopicIdentityUnchanged(String before,String after,String topic) implements StateInvariant {
        public TopicIdentityUnchanged { Objects.requireNonNull(before); Objects.requireNonNull(after); Objects.requireNonNull(topic); if(before.equals(after) || topic.isBlank()) throw new IllegalArgumentException("invalid identity comparison"); }
        @Override public List<EvidenceAssertion.WitnessRequirement> requirements() { return List.of(new EvidenceAssertion.WitnessRequirement(before,"topology",ConsistencyGuarantee.AT_LEAST_FRONTIER),new EvidenceAssertion.WitnessRequirement(after,"topology",ConsistencyGuarantee.AT_LEAST_FRONTIER)); }
        @Override public Optional<String> violation(Evidence evidence) {
            requireOrder(evidence,before,after);
            var a=identity(evidence,before); var b=identity(evidence,after);
            return a.exists() && b.exists() && a.topicId().equals(b.topicId())?Optional.empty():Optional.of("topic identity changed or absent: "+topic);
        }
        private StateValue.TopicTopology identity(Evidence evidence,String witness) {
            var topology=(StateValue.TopologyValue)present(evidence.witness(witness));
            return topology.topics().stream().filter(t->t.topic().equals(topic)).findFirst().orElseThrow(()->new AssertionEvidenceException("witness does not cover "+topic));
        }
    }
    /** Independent leader identity from the topology witness. */
    record LeaderIs(String witness,TopicPartition partition,int broker) implements StateInvariant {
        public LeaderIs { Objects.requireNonNull(witness); Objects.requireNonNull(partition); if(witness.isBlank() || broker<0)throw new IllegalArgumentException("invalid leader invariant"); }
        @Override public List<EvidenceAssertion.WitnessRequirement> requirements(){return List.of(EvidenceAssertion.WitnessRequirement.unordered(witness,"topology"));}
        @Override public Optional<String> violation(Evidence evidence){
            var topology=(StateValue.TopologyValue)present(evidence.witness(witness));
            var t=topology.topics().stream().filter(x->x.topic().equals(partition.topic())).findFirst().orElseThrow(()->new AssertionEvidenceException("topology omits topic"));
            if(!t.exists())return Optional.of("topic missing");
            var leader=t.partitions().stream().filter(x->x.partition()==partition.partition()).findFirst().orElseThrow(()->new AssertionEvidenceException("topology omits partition"));
            return leader.leader()==broker?Optional.empty():Optional.of("wrong leader "+leader.leader()+", expected "+broker);
        }
    }
    /** Independent connection accounting; a missing broker is not a count of zero. */
    record OpenConnections(String witness,int broker,Comparison comparison,long value) implements StateInvariant {
        public OpenConnections { Objects.requireNonNull(witness); Objects.requireNonNull(comparison); if(witness.isBlank() || broker<0 || value<0) throw new IllegalArgumentException("invalid open connection invariant"); }
        @Override public List<EvidenceAssertion.WitnessRequirement> requirements() { return List.of(EvidenceAssertion.WitnessRequirement.unordered(witness,"connection-stats")); }
        @Override public Optional<String> violation(Evidence evidence) {
            var v=(StateValue.ConnectionStatsValue)present(evidence.witness(witness));
            var count=v.brokers().get(broker);
            if(count==null) throw new AssertionEvidenceException("connection witness omits broker "+broker);
            return comparison.holds(count.open(),value)?Optional.empty():Optional.of("broker "+broker+" has "+count.open()+" open connections, expected "+comparison.words()+" "+value);
        }
    }
    /** The high watermark of {@code partition} as the witness shows. */
    record EndOffset(String witness, TopicPartition partition, Comparison comparison, long value) implements StateInvariant {
        public EndOffset {
            Objects.requireNonNull(witness, "witness");
            Objects.requireNonNull(partition, "partition");
            Objects.requireNonNull(comparison, "comparison");
        }

        @Override
        public List<EvidenceAssertion.WitnessRequirement> requirements() {
            return List.of(EvidenceAssertion.WitnessRequirement.unordered(witness, "partition-offsets"));
        }

        @Override
        public Optional<String> violation(Evidence evidence) {
            long end = offsets(evidence, witness, partition).highWatermark();
            return comparison.holds(end, value)
                    ? Optional.empty()
                    : Optional.of("the end of " + partition + " is " + end + ", not " + comparison.words() + " " + value);
        }
    }

    /** The committed offset of {@code partition} as the witness shows. No commit at all is a violation, never a zero. */
    record CommittedOffset(String witness, TopicPartition partition, Comparison comparison, long value) implements StateInvariant {
        public CommittedOffset {
            Objects.requireNonNull(witness, "witness");
            Objects.requireNonNull(partition, "partition");
            Objects.requireNonNull(comparison, "comparison");
        }

        @Override
        public List<EvidenceAssertion.WitnessRequirement> requirements() {
            return List.of(EvidenceAssertion.WitnessRequirement.unordered(witness, "committed-offsets"));
        }

        @Override
        public Optional<String> violation(Evidence evidence) {
            Long committed = commits(evidence, witness).get(partition);
            if (committed == null) {
                return Optional.of("there is no commit for " + partition + ", so it cannot be " + comparison.words() + " " + value);
            }
            return comparison.holds(committed, value)
                    ? Optional.empty()
                    : Optional.of("the commit of " + partition + " is " + committed + ", not " + comparison.words() + " " + value);
        }
    }

    /** No commit exists for {@code partition}: absence is a fact a committed-offsets witness states. */
    record CommittedAbsent(String witness, TopicPartition partition) implements StateInvariant {
        public CommittedAbsent {
            Objects.requireNonNull(witness, "witness");
            Objects.requireNonNull(partition, "partition");
        }

        @Override
        public List<EvidenceAssertion.WitnessRequirement> requirements() {
            return List.of(EvidenceAssertion.WitnessRequirement.unordered(witness, "committed-offsets"));
        }

        @Override
        public Optional<String> violation(Evidence evidence) {
            Long committed = commits(evidence, witness).get(partition);
            return committed == null ? Optional.empty() : Optional.of(partition + " has a commit of " + committed);
        }
    }

    /**
     * The commit of {@code partition} is not beyond its end. The end must have been read at or after the commit (by frontier), or
     * a later commit beyond an earlier end would look like a violation that never happened.
     */
    record CommittedNotBeyondEnd(String committedWitness, String offsetsWitness, TopicPartition partition) implements StateInvariant {
        public CommittedNotBeyondEnd {
            Objects.requireNonNull(committedWitness, "committedWitness");
            Objects.requireNonNull(offsetsWitness, "offsetsWitness");
            Objects.requireNonNull(partition, "partition");
        }

        @Override
        public List<EvidenceAssertion.WitnessRequirement> requirements() {
            return List.of(
                    new EvidenceAssertion.WitnessRequirement(committedWitness, "committed-offsets", ConsistencyGuarantee.AT_LEAST_FRONTIER),
                    new EvidenceAssertion.WitnessRequirement(offsetsWitness, "partition-offsets", ConsistencyGuarantee.AT_LEAST_FRONTIER));
        }

        @Override
        public Optional<String> violation(Evidence evidence) {
            requireOrder(evidence, committedWitness, offsetsWitness);
            Long committed = commits(evidence, committedWitness).get(partition);
            if (committed == null) {
                return Optional.empty();
            }
            long end = offsets(evidence, offsetsWitness, partition).highWatermark();
            return committed <= end ? Optional.empty() : Optional.of("the commit of " + partition + " is " + committed + ", beyond its end " + end);
        }
    }

    /** From {@code before} to {@code after} (read later, by frontier) neither the log start nor the high watermark of {@code partition} went back. */
    record OffsetsNeverRegressed(String before, String after, TopicPartition partition) implements StateInvariant {
        public OffsetsNeverRegressed {
            Objects.requireNonNull(before, "before");
            Objects.requireNonNull(after, "after");
            Objects.requireNonNull(partition, "partition");
        }

        @Override
        public List<EvidenceAssertion.WitnessRequirement> requirements() {
            return List.of(
                    new EvidenceAssertion.WitnessRequirement(before, "partition-offsets", ConsistencyGuarantee.AT_LEAST_FRONTIER),
                    new EvidenceAssertion.WitnessRequirement(after, "partition-offsets", ConsistencyGuarantee.AT_LEAST_FRONTIER));
        }

        @Override
        public Optional<String> violation(Evidence evidence) {
            requireOrder(evidence, before, after);
            StateValue.PartitionOffset then = offsets(evidence, before, partition);
            StateValue.PartitionOffset now = offsets(evidence, after, partition);
            if (now.highWatermark() < then.highWatermark()) {
                return Optional.of("the high watermark of " + partition + " went back from " + then.highWatermark() + " to " + now.highWatermark());
            }
            if (now.logStart() < then.logStart()) {
                return Optional.of("the log start of " + partition + " went back from " + then.logStart() + " to " + now.logStart());
            }
            return Optional.empty();
        }
    }

    private static Set<CapabilityRequirement> coordinatorCapabilities(CoordinatorKind kind) {
        return kind == CoordinatorKind.TRANSACTION
                ? Set.of(new CapabilityRequirement(new CapabilityId("state.field.topology.transaction-coordinator")))
                : Set.of();
    }

    private static String named(CoordinatorKind kind) {
        return kind.name().toLowerCase(java.util.Locale.ROOT);
    }

    /**
     * The coordinator of {@code key} (a group or a transactional id, by {@code kind}) is {@code broker} at every named topology witness. A
     * placement "at both frontiers" names both witnesses, and then they must be placed against each other by their frontiers: a placement shown
     * at a later witness and never at an earlier one is not a placement held across a window.
     */
    record CoordinatorIs(CoordinatorKind kind, String key, int broker, List<String> witnesses) implements StateInvariant {
        public CoordinatorIs {
            Objects.requireNonNull(kind, "kind");
            Objects.requireNonNull(key, "key");
            witnesses = List.copyOf(witnesses);
            if (key.isBlank() || broker < 0 || witnesses.isEmpty() || witnesses.stream().anyMatch(String::isBlank) || witnesses.size() != Set.copyOf(witnesses).size()) {
                throw new IllegalArgumentException("invalid coordinator placement");
            }
        }

        @Override
        public List<EvidenceAssertion.WitnessRequirement> requirements() {
            return witnesses.stream().map(w -> new EvidenceAssertion.WitnessRequirement(w, "topology", ConsistencyGuarantee.AT_LEAST_FRONTIER)).toList();
        }

        @Override
        public Set<CapabilityRequirement> capabilities() {
            return coordinatorCapabilities(kind);
        }

        @Override
        public Optional<String> violation(Evidence evidence) {
            for (int i = 1; i < witnesses.size(); i++) {
                requireOrder(evidence, witnesses.get(i - 1), witnesses.get(i));
            }
            for (String witness : witnesses) {
                int shown = WitnessReading.coordinator(evidence, witness, kind, key);
                if (shown != broker) {
                    return Optional.of(named(kind) + " " + key + " is placed on broker " + shown + " at " + witness + ", not " + broker);
                }
            }
            return Optional.empty();
        }
    }

    /** The coordinator of {@code key} is not the same broker at {@code before} as at {@code after} (read later, by frontier): it moved. */
    record CoordinatorChanged(CoordinatorKind kind, String key, String before, String after) implements StateInvariant {
        public CoordinatorChanged {
            Objects.requireNonNull(kind, "kind");
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(before, "before");
            Objects.requireNonNull(after, "after");
            if (key.isBlank() || before.isBlank() || after.isBlank() || before.equals(after)) {
                throw new IllegalArgumentException("invalid coordinator movement window");
            }
        }

        @Override
        public List<EvidenceAssertion.WitnessRequirement> requirements() {
            return List.of(before, after).stream().map(w -> new EvidenceAssertion.WitnessRequirement(w, "topology", ConsistencyGuarantee.AT_LEAST_FRONTIER)).toList();
        }

        @Override
        public Set<CapabilityRequirement> capabilities() {
            return coordinatorCapabilities(kind);
        }

        @Override
        public Optional<String> violation(Evidence evidence) {
            requireOrder(evidence, before, after);
            int then = WitnessReading.coordinator(evidence, before, kind, key);
            int now = WitnessReading.coordinator(evidence, after, kind, key);
            return then != now ? Optional.empty() : Optional.of(named(kind) + " " + key + " is still on broker " + now + ": its coordinator did not move");
        }
    }

    /** What a transaction's state at a witness must show for the transaction to be resolved the way the experiment claims. */
    enum TransactionResolution {
        /** No open transaction, however it ended: empty, a completed abort or a completed commit. */
        CLOSED,
        /** No open transaction and it ended by abort (or never began a transaction): empty or a completed abort. */
        ABORTED,
        /** No open transaction and it ended by commit: a completed commit. */
        COMMITTED;

        boolean admits(String state) {
            return switch (this) {
                case CLOSED -> Set.of("Empty", "CompleteAbort", "CompleteCommit").contains(state);
                case ABORTED -> Set.of("Empty", "CompleteAbort").contains(state);
                case COMMITTED -> state.equals("CompleteCommit");
            };
        }
    }

    /**
     * The transactional id has no open transaction at the witness, and the one it had (if any) was resolved as {@code resolution} states: its state is
     * a terminal one that resolution admits, with no start time and no partition. A committed transaction therefore fails {@code ABORTED}, as an aborted
     * one fails {@code COMMITTED}, and only {@code CLOSED} does not say how it ended.
     */
    record TransactionResolved(String witness, String transactionalId, TransactionResolution resolution) implements StateInvariant {
        public TransactionResolved {
            Objects.requireNonNull(witness, "witness");
            Objects.requireNonNull(transactionalId, "transactionalId");
            Objects.requireNonNull(resolution, "resolution");
            if (witness.isBlank() || transactionalId.isBlank()) {
                throw new IllegalArgumentException("missing transaction state scope");
            }
        }

        @Override
        public List<EvidenceAssertion.WitnessRequirement> requirements() {
            return List.of(EvidenceAssertion.WitnessRequirement.unordered(witness, "transaction-state"));
        }

        @Override
        public Optional<String> violation(Evidence evidence) {
            StateSnapshot snapshot = evidence.witness(witness);
            if (!(snapshot.query() instanceof StateQuery.TransactionState query) || !query.transactionalId().equals(transactionalId)
                    || !(snapshot.answer() instanceof StateAnswer.Present present) || !(present.value() instanceof StateValue.TransactionStateValue shown)
                    || !shown.transactionalId().equals(transactionalId) || !shown.exists()) {
                throw new AssertionEvidenceException("missing transaction state");
            }
            return resolution.admits(shown.state()) && shown.startMs().isEmpty() && shown.partitions().isEmpty()
                    ? Optional.empty()
                    : Optional.of("transaction " + transactionalId + " is " + shown.state() + ", not resolved as " + resolution.name().toLowerCase(java.util.Locale.ROOT));
        }
    }

    /** How the members of a group at a witness relate to the members at an earlier one. */
    enum MembershipRelation { ANY, SAME, DISJOINT }

    /**
     * The group has exactly {@code count} members at {@code witness}, and is stable when it has any; related as stated to the members at
     * {@code previous} (empty exactly when the relation is {@code ANY}); and, when {@code heartbeatAfter} names a witness, its sole member is the
     * member identity of the last SyncGroup or Heartbeat of the group observed after that witness and through this one.
     */
    record GroupMembers(String group, String witness, int count, String previous, MembershipRelation relation, String heartbeatAfter) implements StateInvariant {
        public GroupMembers {
            Objects.requireNonNull(group, "group");
            Objects.requireNonNull(witness, "witness");
            Objects.requireNonNull(previous, "previous");
            Objects.requireNonNull(relation, "relation");
            Objects.requireNonNull(heartbeatAfter, "heartbeatAfter");
            if (group.isBlank() || witness.isBlank() || count < 0 || (relation == MembershipRelation.ANY) != previous.isEmpty() || !heartbeatAfter.isEmpty() && count != 1) {
                throw new IllegalArgumentException("invalid membership expectation");
            }
        }

        @Override
        public List<EvidenceAssertion.WitnessRequirement> requirements() {
            var needs = new java.util.ArrayList<EvidenceAssertion.WitnessRequirement>();
            needs.add(new EvidenceAssertion.WitnessRequirement(witness, "group-state", ConsistencyGuarantee.AT_LEAST_FRONTIER));
            if (!previous.isEmpty()) {
                needs.add(new EvidenceAssertion.WitnessRequirement(previous, "group-state", ConsistencyGuarantee.AT_LEAST_FRONTIER));
            }
            if (!heartbeatAfter.isEmpty()) {
                needs.add(new EvidenceAssertion.WitnessRequirement(heartbeatAfter, "topology", ConsistencyGuarantee.AT_LEAST_FRONTIER));
            }
            return List.copyOf(needs);
        }

        @Override
        public Set<CapabilityRequirement> capabilities() {
            return heartbeatAfter.isEmpty() ? Set.of() : Set.of(new CapabilityRequirement(ObservationCapabilities.GROUP_MEMBER));
        }

        @Override
        public Optional<String> violation(Evidence evidence) {
            StateValue.GroupStateValue shown = groupState(evidence, witness);
            Set<String> members = memberIds(shown);
            if (members.size() != count || count > 0 && (!shown.exists() || !shown.state().equalsIgnoreCase("stable"))) {
                return Optional.of("unexpected group state " + shown.state() + " members " + members);
            }
            long end = WitnessReading.frontier(evidence, witness);
            if (!previous.isEmpty()) {
                if (WitnessReading.frontier(evidence, previous) > end) {
                    throw new AssertionEvidenceException("membership witness order");
                }
                Set<String> earlier = memberIds(groupState(evidence, previous));
                if (relation == MembershipRelation.SAME && !earlier.equals(members) || relation == MembershipRelation.DISJOINT && !java.util.Collections.disjoint(earlier, members)) {
                    return Optional.of("unexpected membership transition");
                }
            }
            if (!heartbeatAfter.isEmpty()) {
                long start = WitnessReading.frontier(evidence, heartbeatAfter);
                if (start > end) {
                    throw new AssertionEvidenceException("invalid heartbeat window");
                }
                String last = null;
                for (var event : evidence.trace()) {
                    if (event instanceof ScenarioEvent.RequestObserved r && r.sequence() > start && r.sequence() <= end && (r.api().value() == 12 || r.api().value() == 14)
                            && WitnessReading.names(r, group)) {
                        last = r.groupMember().orElseThrow().memberId().orElseThrow(() -> new AssertionEvidenceException("member identity missing"));
                    }
                }
                if (last == null || !members.equals(Set.of(last))) {
                    return Optional.of("sole member is not the observed member");
                }
            }
            return Optional.empty();
        }

        private StateValue.GroupStateValue groupState(Evidence evidence, String name) {
            if (!(evidence.witness(name).answer() instanceof StateAnswer.Present present) || !(present.value() instanceof StateValue.GroupStateValue shown) || !shown.group().equals(group)) {
                throw new AssertionEvidenceException("wrong group witness " + name);
            }
            return shown;
        }

        private static Set<String> memberIds(StateValue.GroupStateValue shown) {
            Set<String> ids = new java.util.HashSet<>();
            for (var member : shown.members()) {
                if (member.memberId().isBlank() || !ids.add(member.memberId())) {
                    throw new AssertionEvidenceException("invalid member identity");
                }
            }
            return ids;
        }
    }

    // ---- reading witnesses (the runner has already refused a missing, unsupported, unavailable or too weak one) ----

    private static StateValue.PartitionOffset offsets(Evidence evidence, String witness, TopicPartition partition) {
        StateValue.PartitionOffset offset = ((StateValue.PartitionOffsetsValue) present(evidence.witness(witness))).offsets().get(partition);
        if (offset == null) {
            throw new AssertionEvidenceException("witness " + witness + " does not cover " + partition + ", so it says nothing about it");
        }
        return offset;
    }

    private static java.util.Map<TopicPartition, Long> commits(Evidence evidence, String witness) {
        return ((StateValue.CommittedOffsetsValue) present(evidence.witness(witness))).offsets();
    }

    private static StateValue present(StateSnapshot snapshot) {
        if (!(snapshot.answer() instanceof studio.goodlabs.kafka.kestrel.domain.state.StateAnswer.Present present)) {
            throw new AssertionEvidenceException("a witness that was not answered with a state cannot be compared");
        }
        return present.value();
    }

    /** {@code first} was read no later than {@code second}, by frontier; otherwise the order is not shown. */
    private static void requireOrder(Evidence evidence, String first, String second) {
        StateSnapshot a = evidence.witness(first);
        StateSnapshot b = evidence.witness(second);
        if (a.frontier().isEmpty() || b.frontier().isEmpty()) {
            throw new AssertionEvidenceException("witnesses " + first + " and " + second + " cannot be placed against each other: a "
                    + "witness without a frontier does not say when it was read");
        }
        if (a.frontier().getAsLong() > b.frontier().getAsLong()) {
            throw new AssertionEvidenceException("witness " + second + " was read before " + first + " (its frontier is earlier), so "
                    + "what it shows relative to " + first + " is no transition");
        }
    }

    /** The oracle's own helper: the kind of query a witness answers, for declared requirements. */
    static String kindOf(StateQuery query) {
        return query.kind();
    }
}
