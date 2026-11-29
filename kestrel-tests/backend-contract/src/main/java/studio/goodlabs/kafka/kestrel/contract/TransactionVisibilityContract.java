// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * Required of a backend that advertises {@code state.field.partition-offsets.last-stable-offset} (D5b-03) or
 * {@code transaction.visibility.isolation} (D3-13, D5b-10): what a transaction does to the visibility of a partition
 * is witnessed, and what a {@code read_committed} and a {@code read_uncommitted} reader see agrees with it. The
 * transactions are made by an unmodified transactional producer and read by unmodified consumers through the
 * {@link TransactionVisibilityTraffic} the backend's test class supplies; a backend advertising either id without it
 * fails, because nothing else could show the witness is true.
 *
 * <ul>
 *   <li>the last stable offset never passes the high watermark, and without a transaction it is the high watermark;
 *   <li>an open transaction pins the last stable offset at the transaction's first record while the high watermark
 *       moves on; committing or aborting it (which appends a marker to the log) releases it to the log end;
 *   <li>{@code read_uncommitted} ends where the high watermark does, {@code read_committed} where the last stable
 *       offset does, and what each can read follows: open records are visible only to {@code read_uncommitted},
 *       committed ones to both, aborted ones only to {@code read_uncommitted}.
 * </ul>
 *
 * <p>These are claims about offsets and about how many records an isolation level delivers, never about their
 * contents: the record log is not witnessed (D5b-01).
 */
public interface TransactionVisibilityContract extends BackendContractFixture {

    CapabilityId LAST_STABLE_OFFSET = new CapabilityId("state.field.partition-offsets.last-stable-offset");
    CapabilityId ISOLATION = new CapabilityId("transaction.visibility.isolation");
    TopicPartition PARTITION = new TopicPartition("contract-topic", 0);

    /** Whether {@code capability} is one this contract proves. */
    static boolean isVisibilityId(CapabilityId capability) {
        return capability.equals(LAST_STABLE_OFFSET) || capability.equals(ISOLATION);
    }

    /** How a backend's test class makes transactions exist and reads them back. */
    interface TransactionVisibilityTraffic {

        /**
         * A new transactional producer begins a transaction on {@code contract-topic}, partition 0, and has
         * {@code records} records acknowledged, without ending it.
         */
        OpenTransaction begin(ClusterSession session, int records);

        /** {@code records} ordinary records, outside any transaction, acknowledged. */
        void produce(ClusterSession session, int records);

        /** A consumer of the partition at the given isolation level, which reads from the start of the log. */
        IsolationView view(ClusterSession session, boolean readCommitted);
    }

    /** What a client was told of a commit: it was acknowledged, or the Kafka error it surfaced (empty for a failure that is not one). */
    record CommitResult(boolean acknowledged, java.util.OptionalInt errorCode) {
        public static final CommitResult ACKNOWLEDGED = new CommitResult(true, java.util.OptionalInt.empty());

        public static CommitResult failed(java.util.OptionalInt errorCode) {
            return new CommitResult(false, errorCode);
        }
    }

    /** A transaction begun and not yet ended. */
    interface OpenTransaction extends AutoCloseable {
        /** Commits the transaction and returns once the commit was acknowledged. */
        void commit();

        /**
         * Commits and reports what the client was told instead of failing: acknowledged, or the Kafka error it
         * surfaced. For a commit whose acknowledgment was lost, either may be true and the commit happened.
         */
        default CommitResult tryCommit() {
            commit();
            return CommitResult.ACKNOWLEDGED;
        }

        /** Aborts the transaction and returns once the abort was acknowledged. */
        void abort();

        /** Gives up the producer. */
        @Override
        void close();
    }

    /** What a consumer of one isolation level sees of the partition now. */
    interface IsolationView {
        /** The end offset the consumer is told: the partition end for its isolation level. */
        long endOffset();

        /** How many records the consumer is delivered when it reads from the start until nothing more comes. */
        int visibleRecords();
    }

    default Optional<TransactionVisibilityTraffic> transactionVisibilityTraffic() {
        return Optional.empty();
    }

    private void assumeAdvertised(CapabilityId capability) {
        Assumptions.assumeTrue(createBackend().capabilities().supports(capability), capability + " is not advertised");
    }

    private TransactionVisibilityTraffic requireTraffic() {
        return transactionVisibilityTraffic().orElseThrow(() -> new AssertionError(
                "the backend advertises transaction visibility but its test class supplies no "
                        + "TransactionVisibilityTraffic to prove it"));
    }

    private void requireWitness() {
        Set<CapabilityId> have = createBackend().capabilities().supported();
        assertThat(have)
                .as("transaction visibility is witnessed through the partition offsets")
                .contains(CoreCapabilities.STATE_INSPECTION, StateQuery.capabilityOf("partition-offsets"));
    }

    private static StateValue.PartitionOffset offsets(ClusterSession session) {
        StateAnswer answer = session.state()
                .snapshot(StateRequest.unordered(new StateQuery.PartitionOffsets(Set.of(PARTITION))))
                .answer();
        assertThat(answer).isInstanceOf(StateAnswer.Present.class);
        StateValue.PartitionOffset offsets =
                ((StateValue.PartitionOffsetsValue) ((StateAnswer.Present) answer).value()).offsets().get(PARTITION);
        long lso = offsets.lastStableOffset().orElseThrow(
                () -> new AssertionError("a backend that advertises the last stable offset reports it"));
        assertThat(lso).as("the last stable offset never passes the high watermark").isLessThanOrEqualTo(offsets.highWatermark());
        return offsets;
    }

    private static void assertOffsets(ClusterSession session, long highWatermark, long lastStable, String when) {
        StateValue.PartitionOffset offsets = offsets(session);
        assertThat(offsets.highWatermark()).as("%s: high watermark", when).isEqualTo(highWatermark);
        assertThat(offsets.lastStableOffset()).as("%s: last stable offset", when).hasValue(lastStable);
    }

    @Test
    default void withoutATransactionTheLastStableOffsetIsTheHighWatermark() {
        assumeAdvertised(LAST_STABLE_OFFSET);
        requireWitness();
        TransactionVisibilityTraffic traffic = requireTraffic();
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            assertOffsets(session, 0, 0, "an empty partition");
            traffic.produce(session, 2);
            assertOffsets(session, 2, 2, "two ordinary records");
        }
    }

    @Test
    default void anOpenTransactionPinsTheLastStableOffsetAtItsFirstRecordAndItsCommitReleasesIt() {
        assumeAdvertised(LAST_STABLE_OFFSET);
        requireWitness();
        TransactionVisibilityTraffic traffic = requireTraffic();
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            traffic.produce(session, 1);
            try (OpenTransaction transaction = traffic.begin(session, 3)) {
                assertOffsets(session, 4, 1, "a transaction of three records is open after one ordinary record");
                traffic.produce(session, 1);
                assertOffsets(session, 5, 1, "the log grows past the open transaction, the stable offset does not");
                transaction.commit();
                assertOffsets(session, 6, 6, "the commit appends a marker and releases the stable offset to the log end");
            }
        }
    }

    @Test
    default void anAbortedTransactionReleasesTheLastStableOffsetToo() {
        assumeAdvertised(LAST_STABLE_OFFSET);
        requireWitness();
        TransactionVisibilityTraffic traffic = requireTraffic();
        try (ClusterSession session = createBackend().start(sampleSpec());
                OpenTransaction transaction = traffic.begin(session, 2)) {
            assertOffsets(session, 2, 0, "an open transaction of two records");
            transaction.abort();
            assertOffsets(session, 3, 3, "the abort appends a marker and releases the stable offset");
        }
    }

    @Test
    default void eachIsolationLevelEndsWhereItsWitnessSaysAndSeesWhatItShould() {
        assumeAdvertised(ISOLATION);
        requireWitness();
        TransactionVisibilityTraffic traffic = requireTraffic();
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            traffic.produce(session, 1);
            try (OpenTransaction transaction = traffic.begin(session, 2)) {
                IsolationView committed = traffic.view(session, true);
                IsolationView uncommitted = traffic.view(session, false);
                StateValue.PartitionOffset open = offsets(session);
                assertThat(uncommitted.endOffset()).as("read_uncommitted ends at the high watermark").isEqualTo(open.highWatermark());
                assertThat(committed.endOffset()).as("read_committed ends at the last stable offset")
                        .isEqualTo(open.lastStableOffset().getAsLong());
                assertThat(committed.visibleRecords()).as("an open transaction is invisible to read_committed").isEqualTo(1);
                assertThat(traffic.view(session, false).visibleRecords())
                        .as("and visible to read_uncommitted").isEqualTo(3);

                transaction.commit();
                StateValue.PartitionOffset done = offsets(session);
                assertThat(traffic.view(session, true).endOffset()).isEqualTo(done.highWatermark());
                assertThat(traffic.view(session, false).endOffset()).isEqualTo(done.highWatermark());
                assertThat(traffic.view(session, true).visibleRecords())
                        .as("a committed transaction is visible to both levels").isEqualTo(3);
                assertThat(traffic.view(session, false).visibleRecords()).isEqualTo(3);
            }
        }
    }

    @Test
    default void anAbortedTransactionIsInvisibleToReadCommittedAndVisibleToReadUncommitted() {
        assumeAdvertised(ISOLATION);
        requireWitness();
        TransactionVisibilityTraffic traffic = requireTraffic();
        try (ClusterSession session = createBackend().start(sampleSpec());
                OpenTransaction transaction = traffic.begin(session, 2)) {
            transaction.abort();
            StateValue.PartitionOffset done = offsets(session);
            assertThat(traffic.view(session, true).endOffset()).isEqualTo(done.highWatermark());
            assertThat(traffic.view(session, true).visibleRecords())
                    .as("aborted records are never delivered to read_committed").isZero();
            assertThat(traffic.view(session, false).visibleRecords())
                    .as("read_uncommitted still reads them (the marker is not a record)").isEqualTo(2);
        }
    }
}
