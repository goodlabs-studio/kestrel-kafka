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
import studio.goodlabs.kafka.kestrel.domain.cluster.BrokerAvailability;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * Required of a backend that advertises {@code cluster.mutation.set-broker-availability}: a broker that is still a member
 * of the cluster can stop admitting connections and be restored, and a crash is the abrupt form. A client of the cluster
 * is the witness, with {@link ConnectionTraffic} (a TCP connection that sends one request and reads the answer):
 *
 * <ul>
 *   <li>Given a connection a broker admitted, when it is made unavailable, then that connection ends, a new connection to
 *       the same endpoint is closed without being served, and when it is restored a new connection is served at the same
 *       endpoint. The brokers and the addresses a client reads (when the backend supplies a
 *       {@link BrokerLifecycleContract.MembershipView}) are the same before and after: availability is not membership;
 *   <li>the trace holds exactly one close per connection, and the ones the outage ended say {@code BROKER_UNAVAILABLE}
 *       (or {@code BROKER_CRASHED} for a crash), never {@code BROKER_REMOVED}, {@code REFUSED} or {@code PEER}: the reason
 *       is the established cause, not the way the socket ended;
 *   <li>when the backend advertises {@code state.read.connection-stats}: Open is zero once the transition returned,
 *       a connection the gate refused is Rejected and never Accepted, and restoring neither resets the counters nor
 *       counts the refusals as admissions;
 *   <li>a broker the cluster does not have is an error, never a no-op.
 * </ul>
 *
 * <p>What completion promises is local: the connections the broker had admitted are closed on the backend, which says
 * nothing of whether a remote client has noticed, so a client is asked only what it is eventually told.
 */
public interface BrokerAvailabilityContract extends ObservationFixture {

    CapabilityId SET_AVAILABILITY = new CapabilityId("cluster.mutation.set-broker-availability");
    CapabilityId CRASHED = new CapabilityId("cluster.mutation.set-broker-availability.crashed");
    CapabilityId CONNECTION_STATS = StateQuery.capabilityOf("connection-stats");

    /** Whether this contract applies to a capability. */
    static boolean isAvailabilityId(CapabilityId id) {
        return id.equals(SET_AVAILABILITY) || id.equals(CRASHED) || id.equals(CONNECTION_STATS);
    }

    private ConnectionTraffic requireConnectionTraffic() {
        return connectionTraffic().orElseThrow(() -> new AssertionError(
                "the backend advertises broker availability but its test class supplies no ConnectionTraffic to prove it"));
    }

    default java.util.Optional<ConnectionTraffic> connectionTraffic() {
        return java.util.Optional.empty();
    }

    private Set<Integer> brokersOf(ClusterSession session) {
        return availabilityMembershipView()
                .map(view -> view.membership(session).brokers())
                .orElse(Set.of(0));
    }

    /** How the test class learns the brokers; absent, the cluster is the single broker 0 of {@link #sampleSpec()}. */
    default java.util.Optional<BrokerLifecycleContract.MembershipView> availabilityMembershipView() {
        return java.util.Optional.empty();
    }

    private void setAll(ClusterSession session, Set<Integer> brokers, BrokerAvailability availability) {
        for (int broker : brokers) {
            session.mutations().execute(new ClusterMutation.SetBrokerAvailability(new BrokerId(broker), availability));
        }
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

    private void unavailableOrCrashed(BrokerAvailability outage, ConnectionCloseReason reason) {
        Assumptions.assumeTrue(
                createBackend().capabilities().supports(SET_AVAILABILITY)
                        && (outage == BrokerAvailability.UNAVAILABLE || createBackend().capabilities().supports(CRASHED)),
                "broker availability is not advertised for " + outage);
        requireObservation();
        ConnectionTraffic traffic = requireConnectionTraffic();
        boolean closeEvents = createBackend().capabilities().supports(ObservationCapabilities.CONNECTION_CLOSED)
                && createBackend().capabilities().supports(ObservationCapabilities.CONNECTION_CLOSED_CONNECTION);

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            // Subscribed before any traffic: a backend retains a bounded number of events, and a subscriber that starts
            // after a client has made requests would be told the beginning is gone.
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.startOfSession());
            Set<Integer> brokers = brokersOf(session);
            var view = availabilityMembershipView();
            var before = view.map(v -> v.membership(session));

            ConnectionTraffic.Connection admitted = traffic.connect(session);
            assertThat(admitted.answered()).as("a broker admits a connection at its endpoint").isTrue();

            setAll(session, brokers, outage);

            assertThat(admitted.answered())
                    .as("%s: the connection the broker had admitted ends once the broker is %s", outage, outage)
                    .isFalse();
            try (ConnectionTraffic.Connection refused = traffic.connect(session)) {
                assertThat(refused.answered())
                        .as("%s: a connection to the unavailable broker is closed without being served", outage)
                        .isFalse();
            }

            setAll(session, brokers, BrokerAvailability.AVAILABLE);
            try (ConnectionTraffic.Connection restored = traffic.connect(session)) {
                assertThat(restored.answered())
                        .as("a restored broker serves a new connection at the same endpoint")
                        .isTrue();
            }
            before.ifPresent(b -> assertThat(view.get().membership(session))
                    .as("availability is not membership: the brokers and their addresses are those it had before")
                    .isEqualTo(b));
            admitted.close();

            if (closeEvents) {
                List<ScenarioEvent.ConnectionClosed> caused = List.of();
                assertThat(probe.awaitFirst(
                                ScenarioEvent.ConnectionClosed.class, c -> c.reason() == reason, observationTimeout()))
                        .as("the close the %s caused says so; subscription error %s; the trace held %s", outage, probe.error(),
                                probe.events().stream()
                                        .filter(e -> e instanceof ScenarioEvent.ConnectionClosed)
                                        .map(e -> ((ScenarioEvent.ConnectionClosed) e).reason() + "@" + e.sequence())
                                        .collect(Collectors.toList()))
                        .isPresent();
                List<ScenarioEvent.ConnectionClosed> closes = probe.events().stream()
                        .filter(e -> e instanceof ScenarioEvent.ConnectionClosed)
                        .map(e -> (ScenarioEvent.ConnectionClosed) e)
                        .toList();
                caused = closes.stream().filter(c -> c.reason() == reason).toList();
                assertThat(caused).as("%s: at least the connection the broker had admitted", outage).isNotEmpty();
                assertThat(closes.stream().map(c -> c.connection().orElseThrow()).collect(Collectors.toList()))
                        .as("exactly one terminal close per connection, whoever closed it")
                        .doesNotHaveDuplicates();
                assertThat(closes)
                        .as("the outage is neither a removal nor a refusal")
                        .noneMatch(c -> c.reason() == ConnectionCloseReason.BROKER_REMOVED
                                || c.reason() == ConnectionCloseReason.REFUSED);
                ObservationAsserts.assertOrderAndCausality(probe.events());
            }
        }
    }

    @Test
    default void anUnavailableBrokerClosesWhatItAdmittedRefusesNewConnectionsAndIsRestoredAtTheSameEndpoint() {
        unavailableOrCrashed(BrokerAvailability.UNAVAILABLE, ConnectionCloseReason.BROKER_UNAVAILABLE);
    }

    @Test
    default void aCrashedBrokerResetsWhatItAdmittedAndTheCloseSaysItWasACrash() {
        unavailableOrCrashed(BrokerAvailability.CRASHED, ConnectionCloseReason.BROKER_CRASHED);
    }

    @Test
    default void connectionStatsCountAdmittedRefusedAndOpenAndSurviveRestoration() {
        Assumptions.assumeTrue(
                createBackend().capabilities().supports(SET_AVAILABILITY)
                        && createBackend().capabilities().supports(CONNECTION_STATS),
                "connection stats are not advertised");
        ConnectionTraffic traffic = requireConnectionTraffic();
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            Set<Integer> brokers = brokersOf(session);
            try (ConnectionTraffic.Connection served = traffic.connect(session)) {
                assertThat(served.answered()).isTrue();
                StateValue.ConnectionStatsValue serving = stats(session);
                assertThat(sum(serving, StateValue.ConnectionCounts::accepted)).as("a served client was admitted").isPositive();
                assertThat(sum(serving, StateValue.ConnectionCounts::open)).as("and is open").isPositive();
                assertThat(sum(serving, StateValue.ConnectionCounts::rejected)).as("nothing was refused yet").isZero();

                setAll(session, brokers, BrokerAvailability.UNAVAILABLE);
                StateValue.ConnectionStatsValue down = stats(session);
                assertThat(sum(down, StateValue.ConnectionCounts::open))
                        .as("completion means every admitted connection is closed locally")
                        .isZero();
                for (int i = 0; i < 2; i++) {
                    try (ConnectionTraffic.Connection refused = traffic.connect(session)) {
                        assertThat(refused.answered()).isFalse();
                    }
                }
                StateValue.ConnectionStatsValue refused = stats(session);
                assertThat(sum(refused, StateValue.ConnectionCounts::rejected))
                        .as("each refusal is Rejected").isEqualTo(2);
                assertThat(sum(refused, StateValue.ConnectionCounts::accepted))
                        .as("and never Accepted")
                        .isEqualTo(sum(down, StateValue.ConnectionCounts::accepted));

                setAll(session, brokers, BrokerAvailability.AVAILABLE);
                try (ConnectionTraffic.Connection restored = traffic.connect(session)) {
                    assertThat(restored.answered()).isTrue();
                    StateValue.ConnectionStatsValue back = stats(session);
                    assertThat(sum(back, StateValue.ConnectionCounts::rejected))
                            .as("restoring does not reset the cumulative counters").isEqualTo(2);
                    assertThat(sum(back, StateValue.ConnectionCounts::accepted))
                            .as("a connection admitted after the restoration is Accepted")
                            .isGreaterThan(sum(refused, StateValue.ConnectionCounts::accepted));
                }
            }
        }
    }

    @Test
    default void aBrokerTheClusterDoesNotHaveIsAnErrorNeverANoOp() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(SET_AVAILABILITY), "availability is not advertised");
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            assertThatThrownBy(() -> session.mutations().execute(new ClusterMutation.SetBrokerAvailability(
                            new BrokerId(97), BrokerAvailability.UNAVAILABLE)))
                    .isInstanceOf(BackendError.class);
        }
    }

    @Test
    default void whatTheBackendDoesNotAdvertiseIsRefusedNamingTheMissingId() {
        Set<CapabilityId> have = createBackend().capabilities().supported();
        Assumptions.assumeTrue(have.contains(SET_AVAILABILITY) && !have.contains(CRASHED), "crash is advertised or availability is not");
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            assertThatThrownBy(() -> session.mutations().execute(new ClusterMutation.SetBrokerAvailability(
                            new BrokerId(0), BrokerAvailability.CRASHED)))
                    .isInstanceOfSatisfying(BackendError.CapabilityMissing.class, e ->
                            assertThat(new HashSet<>(e.missing())).isEqualTo(Set.of(CRASHED)));
        }
    }
}
