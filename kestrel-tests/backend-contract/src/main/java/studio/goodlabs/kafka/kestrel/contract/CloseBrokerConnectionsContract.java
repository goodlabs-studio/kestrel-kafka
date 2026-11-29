// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * Required of a backend that advertises {@code cluster.mutation.close-broker-connections}: the connections a broker has
 * already admitted can be closed in order without changing the broker's availability or membership. A client of the
 * cluster is the witness, with {@link ConnectionTraffic}:
 *
 * <ul>
 *   <li>Given connections a broker admitted, when its connections are closed, then each of them ends, a connection dialled
 *       right afterwards is admitted at the same endpoint and served (the broker never became unavailable), and the trace
 *       holds exactly one close per connection, with the reason {@code CONNECTIONS_CLOSED}: not an outage
 *       ({@code BROKER_UNAVAILABLE}), a removal, a refusal or a peer close;
 *   <li>when the backend advertises {@code state.read.connection-stats}: Open drops by the connections closed, Accepted keeps
 *       counting and Rejected does not increase, because the availability gate was never involved;
 *   <li>when a membership view is supplied, the connections of another broker are untouched and the brokers and addresses a
 *       client reads are those it had before;
 *   <li>a broker the cluster does not have is an error, never a no-op, and a backend that does not advertise the mutation
 *       refuses it naming the exact capability id.
 * </ul>
 *
 * <p>What completion promises is local: the connections are closed on the backend, which says nothing of whether a remote
 * client has noticed, so a client is asked only what it is eventually told.
 */
public interface CloseBrokerConnectionsContract extends ObservationFixture {

    CapabilityId CLOSE_CONNECTIONS = new CapabilityId("cluster.mutation.close-broker-connections");
    CapabilityId CONNECTION_STATS = StateQuery.capabilityOf("connection-stats");

    /** Whether this contract applies to a capability. */
    static boolean isCloseConnectionsId(CapabilityId id) {
        return id.equals(CLOSE_CONNECTIONS);
    }

    private ConnectionTraffic requireCloseTraffic() {
        return closeConnectionsTraffic().orElseThrow(() -> new AssertionError(
                "the backend advertises close-broker-connections but its test class supplies no ConnectionTraffic to prove it"));
    }

    /** How the test class makes a client connect; required to prove the capability. */
    default java.util.Optional<ConnectionTraffic> closeConnectionsTraffic() {
        return java.util.Optional.empty();
    }

    /** How the test class learns the brokers of a cluster of several; absent, the multi-broker behaviour is not proven here. */
    default java.util.Optional<BrokerLifecycleContract.MembershipView> closeConnectionsMembershipView() {
        return java.util.Optional.empty();
    }

    private static ClusterMutation close(int broker) {
        return new ClusterMutation.CloseBrokerConnections(new BrokerId(broker));
    }

    private StateValue.ConnectionStatsValue stats(ClusterSession session) {
        StateAnswer answer = session.state()
                .snapshot(StateRequest.unordered(StateQuery.ConnectionStats.allBrokers()))
                .answer();
        assertThat(answer).as("the backend answers a connection stats read").isInstanceOf(StateAnswer.Present.class);
        return (StateValue.ConnectionStatsValue) ((StateAnswer.Present) answer).value();
    }

    private static long sum(StateValue.ConnectionStatsValue value, java.util.function.ToLongFunction<StateValue.ConnectionCounts> f) {
        return value.brokers().values().stream().mapToLong(f).sum();
    }

    private static List<ScenarioEvent.ConnectionClosed> closes(ObservationProbe probe) {
        return probe.events().stream()
                .filter(e -> e instanceof ScenarioEvent.ConnectionClosed)
                .map(e -> (ScenarioEvent.ConnectionClosed) e)
                .toList();
    }

    private static boolean twoClosedBy(List<ScenarioEvent> events) {
        return events.stream()
                .filter(e -> e instanceof ScenarioEvent.ConnectionClosed c && c.reason() == ConnectionCloseReason.CONNECTIONS_CLOSED)
                .count() >= 2;
    }

    @Test
    default void closingABrokersConnectionsEndsThemKeepsItAvailableAndRecordsOneCloseEach() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(CLOSE_CONNECTIONS),
                "close-broker-connections is not advertised");
        requireObservation();
        ConnectionTraffic traffic = requireCloseTraffic();
        boolean closeEvents = createBackend().capabilities().supports(ObservationCapabilities.CONNECTION_CLOSED)
                && createBackend().capabilities().supports(ObservationCapabilities.CONNECTION_CLOSED_CONNECTION);

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.startOfSession());
            try (ConnectionTraffic.Connection first = traffic.connect(session);
                    ConnectionTraffic.Connection second = traffic.connect(session)) {
                assertThat(first.answered()).as("a broker admits a connection at its endpoint").isTrue();
                assertThat(second.answered()).as("and a second one").isTrue();

                session.mutations().execute(close(0));

                assertThat(first.answered()).as("the first admitted connection ends").isFalse();
                assertThat(second.answered()).as("and so does the second").isFalse();
                try (ConnectionTraffic.Connection fresh = traffic.connect(session)) {
                    assertThat(fresh.answered())
                            .as("the broker is still available: a connection dialled right after is admitted and served")
                            .isTrue();
                }
            }

            if (closeEvents) {
                assertThat(probe.awaitMatching(CloseBrokerConnectionsContract::twoClosedBy, observationTimeout()))
                        .as("the trace holds a CONNECTIONS_CLOSED close for each of the two connections; subscription error %s; held %s",
                                probe.error(),
                                closes(probe).stream().map(c -> c.reason() + "@" + c.sequence()).collect(Collectors.toList()))
                        .isTrue();
                List<ScenarioEvent.ConnectionClosed> all = closes(probe);
                assertThat(all.stream().filter(c -> c.reason() == ConnectionCloseReason.CONNECTIONS_CLOSED))
                        .as("exactly the two connections that were admitted at the moment of the call")
                        .hasSize(2);
                assertThat(all.stream().map(c -> c.connection().orElseThrow()).collect(Collectors.toList()))
                        .as("exactly one terminal close per connection, whoever closed it")
                        .doesNotHaveDuplicates();
                assertThat(all)
                        .as("closing connections is not an outage, a removal, a refusal or a crash")
                        .noneMatch(c -> c.reason() == ConnectionCloseReason.BROKER_UNAVAILABLE
                                || c.reason() == ConnectionCloseReason.BROKER_CRASHED
                                || c.reason() == ConnectionCloseReason.BROKER_REMOVED
                                || c.reason() == ConnectionCloseReason.REFUSED);
                ObservationAsserts.assertOrderAndCausality(probe.events());
            }
        }
    }

    @Test
    default void connectionStatsShowTheClosedConnectionsGoneAndNoRefusal() {
        Assumptions.assumeTrue(
                createBackend().capabilities().supports(CLOSE_CONNECTIONS)
                        && createBackend().capabilities().supports(CONNECTION_STATS),
                "connection stats are not advertised");
        ConnectionTraffic traffic = requireCloseTraffic();
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            try (ConnectionTraffic.Connection first = traffic.connect(session);
                    ConnectionTraffic.Connection second = traffic.connect(session)) {
                assertThat(first.answered()).isTrue();
                assertThat(second.answered()).isTrue();
                StateValue.ConnectionStatsValue before = stats(session);
                assertThat(sum(before, StateValue.ConnectionCounts::open)).as("two clients are open").isGreaterThanOrEqualTo(2);

                session.mutations().execute(close(0));

                StateValue.ConnectionStatsValue after = stats(session);
                assertThat(sum(after, StateValue.ConnectionCounts::open))
                        .as("completion means every admitted connection is closed locally: open drops by the two closed")
                        .isEqualTo(sum(before, StateValue.ConnectionCounts::open) - 2);
                assertThat(sum(after, StateValue.ConnectionCounts::rejected))
                        .as("the availability gate was untouched: nothing is rejected")
                        .isEqualTo(sum(before, StateValue.ConnectionCounts::rejected));
                assertThat(sum(after, StateValue.ConnectionCounts::accepted))
                        .as("closing is not un-admitting: the cumulative accepted count is unchanged")
                        .isEqualTo(sum(before, StateValue.ConnectionCounts::accepted));

                try (ConnectionTraffic.Connection fresh = traffic.connect(session)) {
                    assertThat(fresh.answered()).isTrue();
                    StateValue.ConnectionStatsValue later = stats(session);
                    assertThat(sum(later, StateValue.ConnectionCounts::accepted))
                            .as("a connection dialled afterwards is Accepted")
                            .isEqualTo(sum(after, StateValue.ConnectionCounts::accepted) + 1);
                    assertThat(sum(later, StateValue.ConnectionCounts::rejected))
                            .as("and still nothing is Rejected")
                            .isEqualTo(sum(before, StateValue.ConnectionCounts::rejected));
                }
            }
        }
    }

    @Test
    default void closingOneBrokersConnectionsLeavesAnotherBrokersConnectionsAndTheMembershipAlone() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(CLOSE_CONNECTIONS),
                "close-broker-connections is not advertised");
        var view = closeConnectionsMembershipView();
        Assumptions.assumeTrue(view.isPresent(), "this test class supplies no membership view of a cluster of several brokers");
        ConnectionTraffic traffic = requireCloseTraffic();
        try (ClusterSession session = createBackend().start(sampleSpec().withBrokers(2))) {
            var before = view.get().membership(session);
            assertThat(before.brokers()).as("a cluster of two brokers").hasSize(2);
            List<Integer> brokers = before.brokers().stream().sorted().toList();
            int closed = brokers.get(0);
            int other = brokers.get(1);
            try (ConnectionTraffic.Connection onClosed = traffic.connect(before.addresses().get(closed));
                    ConnectionTraffic.Connection onOther = traffic.connect(before.addresses().get(other))) {
                assertThat(onClosed.answered()).isTrue();
                assertThat(onOther.answered()).isTrue();

                session.mutations().execute(close(closed));

                assertThat(onClosed.answered()).as("the connection to broker %d ends", closed).isFalse();
                assertThat(onOther.answered()).as("the connection to broker %d is untouched", other).isTrue();
                try (ConnectionTraffic.Connection again = traffic.connect(before.addresses().get(closed))) {
                    assertThat(again.answered()).as("broker %d admits a new connection at the same endpoint", closed).isTrue();
                }
            }
            assertThat(view.get().membership(session))
                    .as("closing connections is not membership: the brokers and their addresses are those it had before")
                    .isEqualTo(before);
        }
    }

    @Test
    default void closingTheConnectionsOfABrokerTheClusterDoesNotHaveIsAnErrorNeverANoOp() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(CLOSE_CONNECTIONS),
                "close-broker-connections is not advertised");
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            assertThatThrownBy(() -> session.mutations().execute(close(97)))
                    .isInstanceOfSatisfying(BackendError.NotFound.class, e -> assertThat(e).isNotNull());
        }
    }

    @Test
    default void closingConnectionsIsRefusedNamingTheMissingIdWhenNotAdvertised() {
        Set<CapabilityId> have = createBackend().capabilities().supported();
        Assumptions.assumeTrue(!have.contains(CLOSE_CONNECTIONS), "close-broker-connections is advertised");
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            assertThatThrownBy(() -> session.mutations().execute(close(0)))
                    .isInstanceOfSatisfying(BackendError.CapabilityMissing.class, e ->
                            assertThat(new HashSet<>(e.missing())).contains(CLOSE_CONNECTIONS));
        }
    }
}
