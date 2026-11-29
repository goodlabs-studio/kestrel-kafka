// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.Optional;
import java.util.OptionalLong;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * Required of a backend that advertises {@code state.read.transaction-state}: the state of a transactional id is a witness, and
 * it is the cluster's own. The transactions are made by an unmodified transactional producer through the
 * {@link TransactionStateTraffic} the backend's test class supplies, because nothing else could show the witness is true.
 *
 * <ul>
 *   <li>an open transaction is reported with the partition it has added, the timeout its producer asked for and the time it began;
 *   <li>a transaction that was committed or aborted has nothing open: no partition, no start (never an invented one), and a state
 *       that is not the open one;
 *   <li>an id the cluster never saw does not exist, which is not a producer with no transaction;
 *   <li>reading it is a read: it changes nothing, so the transaction can still be committed, and it is the backend's own
 *       request, never the system under test's, so the trace holds no request for it.
 * </ul>
 *
 * <p>A backend may learn the state by putting a request to its own cluster (the sidecar does, with DescribeTransactions). The
 * last claim is what makes that acceptable: the request is neither observed nor counted, as an owner decision of 2026-11-24
 * requires.
 */
public interface TransactionStateContract extends BackendContractFixture {

    CapabilityId TRANSACTION_STATE = StateQuery.capabilityOf("transaction-state");
    TopicPartition PARTITION = new TopicPartition("contract-topic", 0);
    /** The API key of DescribeTransactions, the request a backend may put to its own cluster to read the state. */
    short DESCRIBE_TRANSACTIONS = 65;
    /** The API key of EndTxn: what the client's own commit is observed as. */
    short END_TXN = 26;

    /** Whether this contract applies to a capability. */
    static boolean isTransactionStateId(CapabilityId id) {
        return id.equals(TRANSACTION_STATE);
    }

    /** How a backend's test class makes transactions exist. */
    interface TransactionStateTraffic extends TrafficClock {

        /**
         * A new transactional producer with this transactional id and this transaction timeout begins a transaction on
         * {@code contract-topic}, partition 0, and has {@code records} records acknowledged, without ending it. Ending the
         * transaction through the returned handle is the client's own commit or abort, and is observed as such.
         */
        TransactionVisibilityContract.OpenTransaction begin(
                ClusterSession session, String transactionalId, Duration timeout, int records);
    }

    default Optional<TransactionStateTraffic> transactionStateTraffic() {
        return Optional.empty();
    }

    private TransactionStateTraffic requireTraffic() {
        return transactionStateTraffic().orElseThrow(() -> new AssertionError(
                "the backend advertises the transaction state witness but its test class supplies no TransactionStateTraffic to prove it"));
    }

    private void assumeAdvertised() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(TRANSACTION_STATE), TRANSACTION_STATE + " is not advertised");
    }

    private static StateValue.TransactionStateValue read(ClusterSession session, String transactionalId) {
        StateSnapshot snapshot = session.state().snapshot(
                new StateRequest(new StateQuery.TransactionState(transactionalId), ConsistencyGuarantee.UNORDERED));
        assertThat(snapshot.answer()).as("the backend answers a transaction state read").isInstanceOf(StateAnswer.Present.class);
        StateValue value = ((StateAnswer.Present) snapshot.answer()).value();
        assertThat(value).isInstanceOf(StateValue.TransactionStateValue.class);
        assertThat(value.answers(snapshot.query())).as("the answer is to the question asked").isTrue();
        return (StateValue.TransactionStateValue) value;
    }

    @Test
    default void anOpenTransactionIsReportedWithItsPartitionItsTimeoutAndItsStart() {
        assumeAdvertised();
        TransactionStateTraffic traffic = requireTraffic();
        try (ClusterSession session = createBackend().start(sampleSpec());
                TransactionVisibilityContract.OpenTransaction open =
                        traffic.begin(session, "contract-txn-open", Duration.ofSeconds(45), 1)) {
            StateValue.TransactionStateValue state = read(session, "contract-txn-open");

            assertThat(state.exists()).isTrue();
            assertThat(state.partitions()).as("the partition the transaction added").containsExactly(PARTITION);
            assertThat(state.timeoutMs()).as("the timeout its producer asked for").isEqualTo(45_000);
            assertThat(state.startMs()).as("when the open transaction began").isPresent();
            assertThat(state.producerId()).isNotNegative();
            assertThat(state.state()).isNotBlank();
            open.commit();
        }
    }

    /**
     * The broker's own timeout (ask 9): a transaction left open past the timeout its producer asked for is aborted by the cluster,
     * not by any client. The witness, not a client's answer, shows it: the partitions it had added are gone, the start is gone, and
     * the producer is still the cluster's. A real broker checks on a cleanup interval, so the wait is generous.
     */
    @Test
    default void aTransactionLeftOpenPastItsTimeoutIsAbortedByTheBrokerAndNothingStaysOpen() throws InterruptedException {
        assumeAdvertised();
        TransactionStateTraffic traffic = requireTraffic();
        try (ClusterSession session = createBackend().start(sampleSpec());
                TransactionVisibilityContract.OpenTransaction open =
                        traffic.begin(session, "contract-txn-expiring", Duration.ofSeconds(1), 1)) {
            StateValue.TransactionStateValue during = read(session, "contract-txn-expiring");
            assertThat(open).as("the transaction is left open: no client ends it").isNotNull();
            assertThat(during.timeoutMs()).as("the short timeout its producer asked for").isEqualTo(1_000);

            long deadline = traffic.nanoTime() + Duration.ofSeconds(30).toNanos();
            StateValue.TransactionStateValue after = during;
            while (!after.partitions().isEmpty() && traffic.nanoTime() < deadline) {
                traffic.elapse(Duration.ofMillis(200));
                after = read(session, "contract-txn-expiring");
            }

            assertThat(after.partitions()).as("the broker aborted the expired transaction: nothing is open").isEmpty();
            assertThat(after.startMs()).as("a transaction that is not open began at no time").isEqualTo(OptionalLong.empty());
            assertThat(after.exists()).as("the producer is still the cluster's").isTrue();
            assertThat(after.producerId()).as("and it is the same producer").isEqualTo(during.producerId());
            assertThat(after.state()).as("the state is no longer the open one").isNotEqualTo(during.state());
        }
    }

    @Test
    default void aTransactionThatEndedHasNothingOpenAndNoStartIsInvented() {
        assumeAdvertised();
        TransactionStateTraffic traffic = requireTraffic();
        for (boolean commit : new boolean[] {true, false}) {
            try (ClusterSession session = createBackend().start(sampleSpec())) {
                String id = commit ? "contract-txn-committed" : "contract-txn-aborted";
                try (TransactionVisibilityContract.OpenTransaction open = traffic.begin(session, id, Duration.ofSeconds(30), 1)) {
                    StateValue.TransactionStateValue during = read(session, id);
                    if (commit) {
                        open.commit();
                    } else {
                        open.abort();
                    }

                    StateValue.TransactionStateValue after = read(session, id);

                    assertThat(after.exists()).as("the producer is still the cluster's").isTrue();
                    assertThat(after.partitions()).as("nothing is open").isEmpty();
                    assertThat(after.startMs()).as("a transaction that is not open began at no time").isEqualTo(OptionalLong.empty());
                    assertThat(after.state()).as("the state is no longer the open one").isNotEqualTo(during.state());
                    assertThat(after.producerId()).as("the producer is the same").isEqualTo(during.producerId());
                }
            }
        }
    }

    @Test
    default void anIdTheClusterNeverSawDoesNotExist() {
        assumeAdvertised();
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            StateValue.TransactionStateValue state = read(session, "contract-txn-never-used");

            assertThat(state.exists()).isFalse();
            assertThat(state.state()).isEmpty();
            assertThat(state.partitions()).isEmpty();
            assertThat(state.startMs()).isEmpty();
        }
    }

    @Test
    default void twoIdsAreToldApart() {
        assumeAdvertised();
        TransactionStateTraffic traffic = requireTraffic();
        try (ClusterSession session = createBackend().start(sampleSpec());
                TransactionVisibilityContract.OpenTransaction first =
                        traffic.begin(session, "contract-txn-first", Duration.ofSeconds(30), 1);
                TransactionVisibilityContract.OpenTransaction second =
                        traffic.begin(session, "contract-txn-second", Duration.ofSeconds(50), 1)) {
            StateValue.TransactionStateValue a = read(session, "contract-txn-first");
            StateValue.TransactionStateValue b = read(session, "contract-txn-second");

            assertThat(a.timeoutMs()).isEqualTo(30_000);
            assertThat(b.timeoutMs()).isEqualTo(50_000);
            assertThat(a.producerId()).as("two transactional ids are two producers").isNotEqualTo(b.producerId());
            first.commit();
            assertThat(read(session, "contract-txn-first").partitions()).isEmpty();
            assertThat(read(session, "contract-txn-second").partitions())
                    .as("ending one transaction leaves the other open").containsExactly(PARTITION);
            second.commit();
        }
    }

    @Test
    default void readingTheStateNeitherDisturbsTheTransactionNorIsTheSystemUnderTestsTraffic() {
        assumeAdvertised();
        Assumptions.assumeTrue(createBackend().capabilities().supports(CoreCapabilities.OBSERVATION),
                "the trace is not advertised, so there is none to hold the backend's own requests out of");
        TransactionStateTraffic traffic = requireTraffic();
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());
            try (TransactionVisibilityContract.OpenTransaction open =
                    traffic.begin(session, "contract-txn-read-only", Duration.ofSeconds(30), 1)) {
                StateValue.TransactionStateValue first = read(session, "contract-txn-read-only");
                for (int i = 0; i < 5; i++) {
                    assertThat(read(session, "contract-txn-read-only"))
                            .as("reading again says the same: nothing the reads did changed the transaction").isEqualTo(first);
                }

                open.commit();

                assertThat(probe.awaitFirst(ScenarioEvent.RequestObserved.class,
                                r -> r.api().value() == END_TXN, Duration.ofSeconds(15)))
                        .as("the client's own commit is observed, after every read")
                        .isPresent();
                assertThat(probe.events())
                        .filteredOn(e -> e instanceof ScenarioEvent.RequestObserved r && r.api().value() == DESCRIBE_TRANSACTIONS)
                        .as("the backend's own requests are not the system under test's, so none is observed")
                        .isEmpty();
            }
        }
    }
}
