// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * Transaction visibility (D7-16), judged on two partition-offsets witnesses and on offsets alone. {@code during} was taken while a
 * transaction was open and {@code after} once it had ended (committed or aborted: this oracle does not say which). It requires
 * that the last stable offset was behind the high watermark during the transaction, that it had met the high watermark after,
 * and that neither offset went backwards between the two. The two witnesses must be placed against each other by a frontier.
 *
 * <p>It states nothing about a record: which records a read-committed consumer sees is a claim about content, and the backend
 * must advertise the {@code state.field.partition-offsets.last-stable-offset} field (kfake: S6b) which is why a backend without
 * it is {@code Unsupported} before anything runs. A witness that does not state a last stable offset cannot be judged, and the
 * oracle never reads "not reported" as zero or as the high watermark.
 */
public final class TransactionVisibilityOracle implements EvidenceAssertion {

    /** The field a backend must advertise for the last stable offset to be reported. */
    public static final CapabilityId LAST_STABLE_OFFSET_FIELD = new CapabilityId("state.field.partition-offsets.last-stable-offset");

    private final String during;
    private final String after;
    private final TopicPartition partition;

    public TransactionVisibilityOracle(String during, String after, TopicPartition partition) {
        this.during = Objects.requireNonNull(during, "during");
        this.after = Objects.requireNonNull(after, "after");
        this.partition = Objects.requireNonNull(partition, "partition");
        if (during.equals(after)) {
            throw new IllegalArgumentException("the open and the ended transaction are two witnesses, not one: " + during);
        }
    }

    public String during() { return during; }

    public String after() { return after; }

    public TopicPartition partition() { return partition; }

    @Override
    public String name() {
        return "transaction visible as offsets on " + partition + ": last stable offset behind the high watermark in " + during
                + ", met it in " + after;
    }

    @Override
    public List<WitnessRequirement> witnesses() {
        return List.of(
                new WitnessRequirement(during, "partition-offsets", ConsistencyGuarantee.AT_LEAST_FRONTIER),
                new WitnessRequirement(after, "partition-offsets", ConsistencyGuarantee.AT_LEAST_FRONTIER));
    }

    @Override
    public Set<CapabilityRequirement> requires() {
        Set<CapabilityRequirement> required = new LinkedHashSet<>(EvidenceAssertion.super.requires());
        required.add(new CapabilityRequirement(LAST_STABLE_OFFSET_FIELD));
        return Set.copyOf(required);
    }

    @Override
    public AssertionResult evaluate(Evidence evidence) {
        StateSnapshot first = evidence.witness(during);
        StateSnapshot second = evidence.witness(after);
        StateValue.PartitionOffset open = offset(first, during);
        StateValue.PartitionOffset ended = offset(second, after);
        if (first.frontier().isEmpty() || second.frontier().isEmpty()) {
            throw new AssertionEvidenceException("witnesses " + during + " and " + after + " cannot be placed against each other: "
                    + "a witness without a frontier does not say when it was read");
        }
        if (first.frontier().getAsLong() > second.frontier().getAsLong()) {
            throw new AssertionEvidenceException("witness " + after + " was read before " + during + ", so it is not the end of that transaction");
        }
        List<String> problems = new java.util.ArrayList<>();
        if (open.lastStableOffset().getAsLong() >= open.highWatermark()) {
            problems.add("in " + during + " the last stable offset " + open.lastStableOffset().getAsLong()
                    + " is not behind the high watermark " + open.highWatermark() + ": no transaction held anything back");
        }
        if (ended.lastStableOffset().getAsLong() != ended.highWatermark()) {
            problems.add("in " + after + " the last stable offset " + ended.lastStableOffset().getAsLong()
                    + " and the high watermark " + ended.highWatermark() + " did not meet: a transaction is still holding something back");
        }
        if (ended.highWatermark() < open.highWatermark()) {
            problems.add("the high watermark went backwards, from " + open.highWatermark() + " to " + ended.highWatermark());
        }
        if (ended.lastStableOffset().getAsLong() < open.lastStableOffset().getAsLong()) {
            problems.add("the last stable offset went backwards, from " + open.lastStableOffset().getAsLong() + " to "
                    + ended.lastStableOffset().getAsLong());
        }
        return problems.isEmpty() ? AssertionResult.pass(name()) : AssertionResult.fail(name(), String.join("; ", problems));
    }

    private StateValue.PartitionOffset offset(StateSnapshot snapshot, String witness) {
        if (!(snapshot.answer() instanceof StateAnswer.Present present)
                || !(present.value() instanceof StateValue.PartitionOffsetsValue offsets)) {
            throw new AssertionEvidenceException("witness " + witness + " was not answered with partition offsets");
        }
        StateValue.PartitionOffset offset = offsets.offsets().get(partition);
        if (offset == null) {
            throw new AssertionEvidenceException("witness " + witness + " does not hold " + partition);
        }
        if (offset.lastStableOffset().isEmpty()) {
            throw new AssertionEvidenceException("witness " + witness + " does not state a last stable offset for " + partition
                    + ": not reported is not the high watermark");
        }
        return offset;
    }

    /** Value equality: two oracles with the same parameters make the same judgement. */
    @Override public boolean equals(Object other) {
        return other instanceof TransactionVisibilityOracle that && java.util.Objects.equals(during, that.during) && java.util.Objects.equals(after, that.after) && java.util.Objects.equals(partition, that.partition);
    }

    @Override public int hashCode() { return java.util.Objects.hash(during, after, partition); }
}
