// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.BrokerAvailability;
import studio.goodlabs.kafka.kestrel.domain.cluster.BrokerEndpoints;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;

/**
 * Required of a backend that advertises {@code cluster.mutation.add-broker} or
 * {@code cluster.mutation.remove-broker}: a broker joins or leaves for good, and a client of the cluster is
 * the witness. Nothing here is proven by an event: the brokers and the controller are read the way a client
 * reads them, and a removed broker's connections are tried with a plain socket.
 *
 * <p>What a lifecycle change does <em>not</em> promise is part of the contract too: the leaders of the
 * partitions may move when a broker is added or removed, so no test depends on one staying put. A broker
 * that is only unavailable, or restarted with its state, is not modelled; a backend that cannot do it
 * advertises nothing for it.
 */
public interface BrokerLifecycleContract extends ObservationFixture {

    CapabilityId ADD_BROKER = new CapabilityId("cluster.mutation.add-broker");
    CapabilityId REMOVE_BROKER = new CapabilityId("cluster.mutation.remove-broker");

    /** The brokers of a cluster and the controller, as a client reads them. */
    record Membership(Set<Integer> brokers, int controller, java.util.Map<Integer, String> addresses) {}

    /** How a client of the cluster learns who its brokers are. */
    interface MembershipView {
        Membership membership(ClusterSession session);

        /**
         * Completes an ordinary Kafka request with a client that knows only this broker address, so the broker
         * is listening and speaks the protocol; fails when it does not.
         */
        void answers(String hostAndPort);
    }

    default Optional<MembershipView> membershipView() {
        return Optional.empty();
    }

    private MembershipView requireMembershipView() {
        return membershipView().orElseThrow(() -> new AssertionError(
                "the backend advertises broker lifecycle but its test class supplies no MembershipView to prove it"));
    }

    private ClusterSpecification brokers(int count) {
        return sampleSpec().withBrokers(count);
    }

    private static void assertControllerIsABroker(Membership membership, String when) {
        assertThat(membership.brokers()).as("the controller %d after %s", membership.controller(), when)
                .contains(membership.controller());
    }

    @Test
    default void anAddedBrokerAppearsForAClientAndNoBrokerChangesItsId() {
        assumeAdvertised(ADD_BROKER);
        MembershipView view = requireMembershipView();

        try (ClusterSession session = createBackend().start(brokers(3))) {
            Membership before = view.membership(session);

            session.mutations().execute(ClusterMutation.AddBroker.next());

            Membership after = view.membership(session);
            assertThat(after.brokers()).as("the brokers after adding one").hasSize(before.brokers().size() + 1)
                    .containsAll(before.brokers());
            assertThat(after.controller()).as("adding a broker does not move the controller").isEqualTo(before.controller());
            assertControllerIsABroker(after, "an added broker");
            Set<Integer> added = new TreeSet<>(after.brokers());
            added.removeAll(before.brokers());
            String address = after.addresses().get(added.iterator().next());
            assertThat(address).as("the added broker has an address").isNotBlank();
            view.answers(address);
        }
    }

    @Test
    default void brokersThatStayKeepTheirIdsAndAddressesWhileOthersComeAndGo() {
        assumeAdvertised(ADD_BROKER);
        assumeAdvertised(REMOVE_BROKER);
        MembershipView view = requireMembershipView();

        try (ClusterSession session = createBackend().start(brokers(3))) {
            Membership start = view.membership(session);
            int removed = start.brokers().stream().filter(id -> id != start.controller()).findFirst().orElseThrow();
            session.mutations().execute(ClusterMutation.AddBroker.next());
            session.mutations().execute(new ClusterMutation.RemoveBroker(new BrokerId(removed)));

            Membership after = view.membership(session);
            start.addresses().forEach((id, address) -> {
                if (id != removed) {
                    assertThat(after.addresses()).as("broker %d after an add and the removal of %d", id, removed)
                            .containsEntry(id, address);
                }
            });
            assertThat(after.addresses()).as("the removed broker is not told to anyone").doesNotContainKey(removed);
        }
    }

    @Test
    default void theControllerIsTheSameWhileNothingChangesAndStaysWhenAnotherBrokerGoes() {
        assumeAdvertised(REMOVE_BROKER);
        MembershipView view = requireMembershipView();

        try (ClusterSession session = createBackend().start(brokers(3))) {
            Membership first = view.membership(session);
            for (int read = 0; read < 3; read++) {
                assertThat(view.membership(session).controller()).as("read %d, nothing has changed", read + 2)
                        .isEqualTo(first.controller());
            }
            int removed = first.brokers().stream().filter(id -> id != first.controller()).findFirst().orElseThrow();

            session.mutations().execute(new ClusterMutation.RemoveBroker(new BrokerId(removed)));

            assertThat(view.membership(session).controller())
                    .as("removing a broker that is not the controller leaves the controller where it was")
                    .isEqualTo(first.controller());
        }
    }

    @Test
    default void aBrokerAddedAfterARemovalIsNotGivenTheIdOfTheRemovedOne() {
        assumeAdvertised(ADD_BROKER);
        assumeAdvertised(REMOVE_BROKER);
        MembershipView view = requireMembershipView();

        try (ClusterSession session = createBackend().start(brokers(3))) {
            Membership start = view.membership(session);
            int removed = start.brokers().stream().filter(id -> id != start.controller()).findFirst().orElseThrow();
            session.mutations().execute(new ClusterMutation.RemoveBroker(new BrokerId(removed)));

            session.mutations().execute(ClusterMutation.AddBroker.next());

            assertThat(view.membership(session).brokers())
                    .as("a client that remembers broker %d must not meet a different broker under that id", removed)
                    .doesNotContain(removed);
        }
    }

    @Test
    default void aBrokerAddedWithAnIdHasThatIdAndAnIdInUseIsRefused() {
        assumeAdvertised(ADD_BROKER);
        MembershipView view = requireMembershipView();

        try (ClusterSession session = createBackend().start(brokers(2))) {
            session.mutations().execute(ClusterMutation.AddBroker.withId(10));

            assertThat(view.membership(session).brokers()).contains(10);
            assertThatThrownBy(() -> session.mutations().execute(ClusterMutation.AddBroker.withId(10)))
                    .as("an id that is in the cluster is already-exists (#160)")
                    .isInstanceOf(BackendError.AlreadyExists.class);
            assertThatThrownBy(() -> session.mutations().execute(ClusterMutation.AddBroker.withId(0)))
                    .as("an id the cluster started with is already-exists (#160)")
                    .isInstanceOf(BackendError.AlreadyExists.class);
            assertThat(view.membership(session).brokers()).as("a refused add changes nothing").hasSize(3);
        }
    }

    @Test
    default void aRemovedBrokerIsGoneForAClientAndItsConnectionsEnd() throws IOException {
        assumeAdvertised(REMOVE_BROKER);
        MembershipView view = requireMembershipView();

        try (ClusterSession session = createBackend().start(brokers(3))) {
            Membership before = view.membership(session);
            int removed = before.brokers().stream().filter(id -> id != before.controller()).findFirst().orElseThrow();
            InetSocketAddress address = address(before.addresses().get(removed));

            try (Socket connected = new Socket()) {
                connected.connect(address, 5_000);
                connected.setSoTimeout(5_000);
                servesAKafkaRequest(connected);

                session.mutations().execute(new ClusterMutation.RemoveBroker(new BrokerId(removed)));

                Membership after = view.membership(session);
                assertThat(after.brokers()).as("the brokers after removing %d", removed)
                        .doesNotContain(removed).hasSize(before.brokers().size() - 1);
                assertControllerIsABroker(after, "a removal");
                assertThat(endsWithoutAnswering(connected)).as("a connection to the removed broker was ended").isTrue();
            }
            assertThat(accepts(address)).as("the removed broker accepts no new connection").isFalse();
        }
    }

    @Test
    default void aRemovalThatCannotHappenIsAnErrorAndChangesNothing() {
        assumeAdvertised(REMOVE_BROKER);
        MembershipView view = requireMembershipView();

        try (ClusterSession session = createBackend().start(brokers(3))) {
            Membership before = view.membership(session);

            assertThatThrownBy(() -> session.mutations().execute(new ClusterMutation.RemoveBroker(new BrokerId(99))))
                    .as("a broker that is not in the cluster is not-found (#160)").isInstanceOf(BackendError.NotFound.class);

            assertThat(view.membership(session)).isEqualTo(before);
        }
        try (ClusterSession session = createBackend().start(brokers(1))) {
            Membership before = view.membership(session);
            int only = before.brokers().iterator().next();

            assertThatThrownBy(() -> session.mutations().execute(new ClusterMutation.RemoveBroker(new BrokerId(only))))
                    .as("the last broker: a removal the cluster cannot admit is invalid-argument (#160)")
                    .isInstanceOf(BackendError.InvalidArgument.class);

            assertThat(view.membership(session).brokers()).containsExactly(only);
        }
    }

    @Test
    default void removingTheControllerIsRefusedOrLeavesALiveOne() {
        assumeAdvertised(REMOVE_BROKER);
        MembershipView view = requireMembershipView();

        try (ClusterSession session = createBackend().start(brokers(3))) {
            Membership before = view.membership(session);
            try {
                session.mutations().execute(new ClusterMutation.RemoveBroker(new BrokerId(before.controller())));
            } catch (BackendError refused) {
                assertThat(refused).as("a controller that cannot be removed is invalid-argument (#160)")
                        .isInstanceOf(BackendError.InvalidArgument.class);
                assertThat(view.membership(session)).as("a refused removal of the controller changes nothing")
                        .isEqualTo(before);
                return;
            }
            Membership after = view.membership(session);
            assertThat(after.brokers()).as("the removed controller").doesNotContain(before.controller())
                    .hasSize(before.brokers().size() - 1);
            assertControllerIsABroker(after, "the removal of the controller");
        }
    }

    @Test
    default void theControllerIsAlwaysABrokerThroughAddsAndRemovals() {
        assumeAdvertised(REMOVE_BROKER);
        assumeAdvertised(ADD_BROKER);
        MembershipView view = requireMembershipView();

        try (ClusterSession session = createBackend().start(brokers(3))) {
            Membership start = view.membership(session);
            assertControllerIsABroker(start, "start");

            session.mutations().execute(ClusterMutation.AddBroker.next());
            assertControllerIsABroker(view.membership(session), "an add");

            Membership beforeRemoval = view.membership(session);
            // Whatever the backend does with the controller, a client is never told about one that is gone.
            try {
                session.mutations().execute(new ClusterMutation.RemoveBroker(new BrokerId(beforeRemoval.controller())));
            } catch (BackendError refused) {
                assertThat(view.membership(session)).as("a refused removal of the controller changes nothing")
                        .isEqualTo(beforeRemoval);
            }
            assertControllerIsABroker(view.membership(session), "the removal of the controller was tried");
        }
    }

    @Test
    default void theConnectionsOfARemovedBrokerAreClosedAndRecordedAsItsRemoval() throws IOException {
        assumeAdvertised(REMOVE_BROKER);
        assumeAdvertised(ObservationCapabilities.CONNECTION_CLOSED);
        requireObservation();
        MembershipView view = requireMembershipView();

        try (ClusterSession session = createBackend().start(brokers(3))) {
            Membership before = view.membership(session);
            int removed = before.brokers().stream().filter(id -> id != before.controller()).findFirst().orElseThrow();
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());

            try (Socket connected = new Socket()) {
                connected.connect(address(before.addresses().get(removed)), 5_000);
                connected.setSoTimeout(5_000);
                // The connection is accepted and served before the broker goes, not merely connected.
                servesAKafkaRequest(connected);
                session.mutations().execute(new ClusterMutation.RemoveBroker(new BrokerId(removed)));

                probe.awaitFirst(ScenarioEvent.ConnectionClosed.class,
                                closed -> closed.reason() == ConnectionCloseReason.BROKER_REMOVED, observationTimeout())
                        .orElseThrow(() -> new AssertionError("the removal of a broker closed a connection that was not recorded as such"));
                assertThat(closedByTheOtherSide(connected))
                        .as("the connection that was being served when the broker was removed is closed")
                        .isTrue();
            }
            // Only what the removal must have produced: other closes in the stream (a client closing its own
            // connection, say) are not this test's to judge, because a close names no connection.
            RemovalEvidence.assertRecorded(probe.events());
        }
    }

    // --- the incarnation of a broker id: a removal ends it, an add begins another ---

    CapabilityId ADD_BROKER_NEW_ENDPOINT = new CapabilityId("cluster.mutation.add-broker.new-endpoint");
    CapabilityId SET_AVAILABILITY_CRASHED = new CapabilityId("cluster.mutation.set-broker-availability.crashed");

    private static List<ScenarioEvent.ControllerMoved> controllerMoves(ObservationProbe probe) {
        return probe.events().stream().filter(e -> e instanceof ScenarioEvent.ControllerMoved)
                .map(e -> (ScenarioEvent.ControllerMoved) e).toList();
    }

    /**
     * The controller of a cluster can be removed (a KRaft cluster re-elects; here there is no election engine): the lowest surviving broker id
     * is the controller every client reads afterwards, and the move is recorded once, naming the broker that left and the one chosen. Removing a
     * broker that is not the controller moves nothing and records nothing.
     */
    @Test
    default void removingTheControllerSelectsTheLowestSurvivingBrokerAndRecordsTheMove() {
        assumeAdvertised(REMOVE_BROKER);
        Assumptions.assumeTrue(createBackend().capabilities().supports(ObservationCapabilities.CONTROLLER_MOVED),
                "the move of the controller is not advertised as an event");
        requireObservation();
        MembershipView view = requireMembershipView();

        try (ClusterSession session = createBackend().start(brokers(3))) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.startOfSession());
            Membership before = view.membership(session);
            int ordinary = before.brokers().stream().filter(id -> id != before.controller()).findFirst().orElseThrow();

            session.mutations().execute(new ClusterMutation.RemoveBroker(new BrokerId(ordinary)));
            Membership afterOrdinary = view.membership(session);
            assertThat(afterOrdinary.controller()).as("removing a broker that is not the controller moves nothing").isEqualTo(before.controller());
            assertThat(controllerMoves(probe)).as("and records nothing").isEmpty();

            int removed = afterOrdinary.controller();
            int expected = afterOrdinary.brokers().stream().filter(id -> id != removed).min(Integer::compare).orElseThrow();
            session.mutations().execute(new ClusterMutation.RemoveBroker(new BrokerId(removed)));
            Membership after = view.membership(session);
            assertThat(after.brokers()).as("the controller left").doesNotContain(removed);
            assertThat(after.controller()).as("the lowest surviving broker is the controller a client reads").isEqualTo(expected);
            assertThat(probe.awaitMatching(events -> controllerMoves(probe).size() == 1, observationTimeout()))
                    .as("the move is recorded").isTrue();
            ScenarioEvent.ControllerMoved moved = controllerMoves(probe).get(0);
            assertThat(moved.fromBroker()).isEqualTo(removed);
            assertThat(moved.toBroker()).isEqualTo(expected);
        }
    }

    /**
     * A broker that was crashed and is replaced (removed, then added under its id) comes back serving at the endpoint its id maps to: the
     * outage belonged to the incarnation that left (F-CTL-2; a replaced or restarted real broker serves). A broker that is crashed and stays a
     * member keeps refusing, so the reset is the removal's and not a loosening of the outage.
     */
    @Test
    default void aCrashedBrokerThatIsReplacedServesAgainAtTheEndpointOfItsId() {
        assumeAdvertised(REMOVE_BROKER);
        assumeAdvertised(ADD_BROKER);
        assumeAdvertised(SET_AVAILABILITY_CRASHED);
        MembershipView view = requireMembershipView();
        int base = freePortRange(3);

        try (ClusterSession session = createBackend().start(brokers(3).withEndpoints(BrokerEndpoints.LOOPBACK.pinnedAt(base)))) {
            Membership before = view.membership(session);
            int replaced = before.brokers().stream().filter(id -> id != before.controller()).findFirst().orElseThrow();
            int stays = before.brokers().stream().filter(id -> id != before.controller() && id != replaced).findFirst().orElseThrow();
            String address = before.addresses().get(replaced);

            session.mutations().execute(new ClusterMutation.SetBrokerAvailability(new BrokerId(replaced), BrokerAvailability.CRASHED));
            session.mutations().execute(new ClusterMutation.SetBrokerAvailability(new BrokerId(stays), BrokerAvailability.CRASHED));
            session.mutations().execute(new ClusterMutation.RemoveBroker(new BrokerId(replaced)));
            session.mutations().execute(ClusterMutation.AddBroker.withId(replaced));

            assertThat(view.membership(session).addresses().get(replaced)).as("its id maps to the same endpoint").isEqualTo(address);
            view.answers(address);
            assertThatThrownBy(() -> view.answers(before.addresses().get(stays)))
                    .as("a crashed broker that stayed a member still refuses").isInstanceOf(Throwable.class);
        }
    }

    /**
     * A broker added under the id of one that was removed, asking for a new endpoint, listens on another address and serves there; the endpoint
     * it left no longer accepts. Without the request it comes back where its id maps to (the negative control).
     */
    @Test
    default void aBrokerAddedAgainOnANewEndpointIsAnotherAddressAndTheOldOneIsRetired() {
        assumeAdvertised(REMOVE_BROKER);
        assumeAdvertised(ADD_BROKER);
        assumeAdvertised(ADD_BROKER_NEW_ENDPOINT);
        MembershipView view = requireMembershipView();
        int base = freePortRange(3);

        try (ClusterSession session = createBackend().start(brokers(3).withEndpoints(BrokerEndpoints.LOOPBACK.pinnedAt(base)))) {
            Membership before = view.membership(session);
            int moved = before.brokers().stream().filter(id -> id != before.controller()).findFirst().orElseThrow();
            String old = before.addresses().get(moved);

            ClusterMutation.AddBroker rehomed = ClusterMutation.AddBroker.withIdOnNewEndpoint(moved);
            assertThat(rehomed.requiredCapabilities()).contains(ADD_BROKER_NEW_ENDPOINT);
            session.mutations().execute(new ClusterMutation.RemoveBroker(new BrokerId(moved)));
            session.mutations().execute(rehomed);

            String now = view.membership(session).addresses().get(moved);
            assertThat(now).as("the broker re-homed: its id is at another address").isNotEqualTo(old);
            view.answers(now);
            assertThat(accepts(address(old))).as("the endpoint it left is retired").isFalse();

            session.mutations().execute(new ClusterMutation.RemoveBroker(new BrokerId(moved)));
            session.mutations().execute(ClusterMutation.AddBroker.withId(moved));
            String mapped = view.membership(session).addresses().get(moved);
            assertThat(mapped).as("without the request the id maps to its own port again").isEqualTo(old);
        }
    }

    /** The first port of a run of {@code count} that nothing listens on right now. */
    private static int freePortRange(int count) {
        for (int base = 21_000; base < 60_000; base += 41) {
            java.util.List<java.net.ServerSocket> held = new java.util.ArrayList<>();
            boolean free = true;
            try {
                for (int i = 0; i < count && free; i++) {
                    java.net.ServerSocket socket = new java.net.ServerSocket();
                    held.add(socket);
                    try {
                        socket.bind(new InetSocketAddress("127.0.0.1", base + i));
                    } catch (IOException e) {
                        free = false;
                    }
                }
            } catch (IOException e) {
                free = false;
            } finally {
                for (java.net.ServerSocket socket : held) {
                    try {
                        socket.close();
                    } catch (IOException ignored) {
                        // released on a best-effort basis; the next scan finds out
                    }
                }
            }
            if (free) {
                return base;
            }
        }
        throw new AssertionError("no free port range for the contract");
    }

    @Test
    default void aLifecycleChangeTheBackendDoesNotAdvertiseIsRefusedNotIgnored() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(CoreCapabilities.CLUSTER_MUTATION),
                "cluster mutation is not advertised, so refusal is the general contract's");
        boolean any = false;
        for (var entry : java.util.Map.of(
                ADD_BROKER, ClusterMutation.AddBroker.next(),
                REMOVE_BROKER, new ClusterMutation.RemoveBroker(new BrokerId(0))).entrySet()) {
            if (createBackend().capabilities().supports(entry.getKey())) {
                continue;
            }
            any = true;
            try (ClusterSession session = createBackend().start(brokers(2))) {
                assertThatThrownBy(() -> session.mutations().execute(entry.getValue()))
                        .as("%s is not advertised", entry.getKey())
                        .isInstanceOfSatisfying(BackendError.CapabilityMissing.class, refused ->
                                assertThat(refused.missing()).contains(entry.getKey()));
            }
        }
        Assumptions.assumeTrue(any, "both lifecycle changes are advertised, so there is nothing to refuse");
    }

    private static InetSocketAddress address(String hostAndPort) {
        int colon = hostAndPort.lastIndexOf(':');
        return new InetSocketAddress(hostAndPort.substring(0, colon), Integer.parseInt(hostAndPort.substring(colon + 1)));
    }

    /** An ApiVersions (v0) exchange: the broker has accepted the connection and is serving it. */
    /** True once the other side has closed the connection: end of stream or a reset; a silent socket is not closed. */
    private static boolean closedByTheOtherSide(Socket connected) {
        try {
            int read;
            do {
                read = connected.getInputStream().read();
            } while (read >= 0);
            return true;
        } catch (SocketTimeoutException silent) {
            return false;
        } catch (IOException reset) {
            return true;
        }
    }

    private static void servesAKafkaRequest(Socket connected) throws IOException {
        java.io.DataOutputStream out = new java.io.DataOutputStream(connected.getOutputStream());
        out.writeInt(10); // api key, version, correlation id, and a null client id
        out.writeShort(18);
        out.writeShort(0);
        out.writeInt(1);
        out.writeShort(-1);
        out.flush();
        java.io.DataInputStream in = new java.io.DataInputStream(connected.getInputStream());
        int size = in.readInt();
        assertThat(size).as("the size of the response to ApiVersions").isPositive();
        in.readFully(new byte[size]);
    }

    /** True when the peer ended the connection (end of stream or a reset), false when it was still open. */
    private static boolean endsWithoutAnswering(Socket connected) {
        try {
            return connected.getInputStream().read() == -1;
        } catch (SocketTimeoutException stillOpen) {
            return false;
        } catch (IOException reset) {
            return true;
        }
    }

    private static boolean accepts(InetSocketAddress address) {
        try (Socket probe = new Socket()) {
            probe.connect(address, 2_000);
            return true;
        } catch (IOException refused) {
            return false;
        }
    }
}
