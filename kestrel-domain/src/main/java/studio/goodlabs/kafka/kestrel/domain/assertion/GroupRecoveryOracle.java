// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * A consumer group recovered (D7-15), judged on the group-state witness taken after the workload: it exists, it is stable, it
 * has at least the members required and every required partition is assigned to exactly one of them. With a witness taken
 * before the fault it also requires that the same group moved on, its generation (or epoch) strictly higher: a group that never
 * rebalanced did not recover from anything. The two witnesses must be placed against each other by a frontier, or the
 * oracle cannot decide. The baseline must exist and identify the same group; known incompatible protocols
 * and duplicate member identities are invalid evidence.
 *
 * <p>The state is what the backend holds, not what a member has acted on: this judges assignment and epoch, and a recovery of
 * a client's committed offsets is judged by a {@link StateInvariantOracle} on a committed-offsets witness. The backend must
 * advertise {@code state.read.group-state} (kfake: the classic protocol, S3), which is why a backend without it is
 * {@code Unsupported} before anything runs.
 */
public final class GroupRecoveryOracle implements EvidenceAssertion {

    private final String after;
    private final Optional<String> before;
    private final Set<TopicPartition> assigned;
    private final int minimumMembers;

    public GroupRecoveryOracle(String after, Optional<String> before, Set<TopicPartition> assigned, int minimumMembers) {
        this.after = Objects.requireNonNull(after, "after");
        this.before = Objects.requireNonNull(before, "before");
        this.assigned = Set.copyOf(assigned);
        this.minimumMembers = minimumMembers;
        if (this.assigned.isEmpty()) {
            throw new IllegalArgumentException("a group recovery names the partitions that must be assigned");
        }
        if (minimumMembers < 1) {
            throw new IllegalArgumentException("a recovered group has at least one member: " + minimumMembers);
        }
    }

    public String after() { return after; }
    public Optional<String> before() { return before; }
    public Set<TopicPartition> assigned() { return assigned; }
    public int minimumMembers() { return minimumMembers; }

    @Override
    public String name() {
        return "group recovered: stable, " + minimumMembers + "+ member(s), " + new TreeSet<>(assigned.stream().map(TopicPartition::toString).toList())
                + " each assigned once" + before.map(w -> ", epoch advanced since " + w).orElse("");
    }

    @Override
    public List<WitnessRequirement> witnesses() {
        ConsistencyGuarantee needed = before.isPresent() ? ConsistencyGuarantee.AT_LEAST_FRONTIER : ConsistencyGuarantee.UNORDERED;
        List<WitnessRequirement> needs = new ArrayList<>();
        needs.add(new WitnessRequirement(after, "group-state", needed));
        before.ifPresent(w -> needs.add(new WitnessRequirement(w, "group-state", needed)));
        return needs;
    }

    @Override
    public AssertionResult evaluate(Evidence evidence) {
        StateValue.GroupStateValue group = group(evidence, after);
        List<String> problems = new ArrayList<>();
        if (!group.exists()) {
            return AssertionResult.fail(name(), "group " + group.group() + " does not exist");
        }
        if (!group.state().equalsIgnoreCase("stable")) {
            problems.add("the group is " + group.state() + ", not stable");
        }
        if (group.members().size() < minimumMembers) {
            problems.add("the group has " + group.members().size() + " member(s), fewer than " + minimumMembers);
        }
        Map<TopicPartition, Integer> owners = new HashMap<>();
        Set<String> memberIds = new HashSet<>();
        for (StateValue.GroupMemberState member : group.members()) {
            if (!memberIds.add(member.memberId())) {
                throw new AssertionEvidenceException("duplicate member identity " + member.memberId() + " in witness " + after);
            }
            member.assignment().forEach((topic, partitions) -> partitions.forEach(partition ->
                    owners.merge(new TopicPartition(topic, partition), 1, Integer::sum)));
        }
        for (TopicPartition partition : new TreeSet<>(assigned.stream().map(TopicPartition::toString).toList()).stream()
                .map(text -> assigned.stream().filter(tp -> tp.toString().equals(text)).findFirst().orElseThrow()).toList()) {
            int count = owners.getOrDefault(partition, 0);
            if (count != 1) {
                problems.add(partition + " is assigned to " + count + " member(s), not exactly one");
            }
        }
        if (before.isPresent()) {
            var first = evidence.witness(before.get());
            var second = evidence.witness(after);
            if (first.frontier().isEmpty() || second.frontier().isEmpty()) {
                throw new AssertionEvidenceException("witnesses " + before.get() + " and " + after + " cannot be placed against each other: "
                        + "a witness without a frontier does not say when it was read");
            }
            if (first.frontier().getAsLong() > second.frontier().getAsLong()) {
                throw new AssertionEvidenceException("witness " + after + " was read before " + before.get() + ", so it is no recovery from it");
            }
            StateValue.GroupStateValue previous = group(evidence, before.get());
            if (!previous.group().equals(group.group()) || !previous.exists()) {
                throw new AssertionEvidenceException("recovery requires an existing baseline of the same group");
            }
            if (previous.protocol().isPresent() && group.protocol().isPresent()
                    && !previous.protocol().equals(group.protocol())) {
                throw new AssertionEvidenceException("epochs of different group protocols are not comparable");
            }
            long was = previous.epoch();
            if (group.epoch() <= was) {
                problems.add("the epoch is " + group.epoch() + ", not beyond " + was + ": the group never rebalanced, so it did not recover from anything");
            }
        }
        return problems.isEmpty() ? AssertionResult.pass(name()) : AssertionResult.fail(name(), String.join("; ", problems));
    }

    private static StateValue.GroupStateValue group(Evidence evidence, String witness) {
        if (!(evidence.witness(witness).answer() instanceof studio.goodlabs.kafka.kestrel.domain.state.StateAnswer.Present present)) {
            throw new AssertionEvidenceException("witness " + witness + " was not answered with a state");
        }
        return (StateValue.GroupStateValue) present.value();
    }

    /** Value equality: two oracles with the same parameters make the same judgement. */
    @Override public boolean equals(Object other) {
        return other instanceof GroupRecoveryOracle that && java.util.Objects.equals(after, that.after) && java.util.Objects.equals(before, that.before) && java.util.Objects.equals(assigned, that.assigned) && java.util.Objects.equals(minimumMembers, that.minimumMembers);
    }

    @Override public int hashCode() { return java.util.Objects.hash(after, before, assigned, minimumMembers); }
}
