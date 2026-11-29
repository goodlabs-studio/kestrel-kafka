// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.BrokerEndpoints;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;

/**
 * Required of a backend that advertises {@link CoreCapabilities#CLUSTER_ENDPOINTS}: the brokers bind
 * one host and advertise another, on ports that can be pinned, and what a client is told is what it can
 * use. Skipped only when the capability is not advertised; a backend that does not advertise it must
 * refuse a scenario that needs it.
 *
 * <p>The advertised addresses are read the way a client reads them, from Metadata, so the backend's test
 * class supplies a {@link BrokerView} backed by an unmodified Kafka client. A backend that advertises the
 * capability without one fails: the bootstrap addresses the session reports are the backend's own claim
 * and cannot show what Metadata says.
 */
public interface EndpointsContract extends BackendContractFixture {

    /** One broker as a client sees it in Metadata. */
    record BrokerAddress(int nodeId, String host, int port) {
        public String hostPort() {
            return host + ":" + port;
        }
    }

    /** How a client of the cluster learns where the brokers are. */
    interface BrokerView {
        List<BrokerAddress> brokers(ClusterSession session);
    }

    default Optional<BrokerView> brokerView() {
        return Optional.empty();
    }

    private void assumeEndpointsAdvertised() {
        Assumptions.assumeTrue(
                createBackend().capabilities().supports(CoreCapabilities.CLUSTER_ENDPOINTS),
                "cluster.endpoints is not advertised, so its contract does not apply");
    }

    private BrokerView requireBrokerView() {
        return brokerView().orElseThrow(() -> new AssertionError(
                "the backend advertises cluster.endpoints but its test class supplies no BrokerView to prove it"));
    }

    private ClusterSpecification threeBrokers(BrokerEndpoints endpoints) {
        return sampleSpec().withBrokers(3).withEndpoints(endpoints);
    }

    private static boolean reachable(String host, int port) {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(host, port), 5_000);
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    /** A loopback address other than the default one, for telling a bind host apart from it. */
    String ALTERNATE_LOOPBACK = "127.0.0.2";

    private static boolean canBind(String host) {
        try (ServerSocket socket = new ServerSocket()) {
            socket.bind(new InetSocketAddress(host, 0));
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    /** Waits briefly for a port to be bindable again; a listener that is never closed never is. */
    private static void awaitReleased(int port, String after) throws InterruptedException {
        long deadline = System.nanoTime() + 5_000_000_000L;
        while (true) {
            try (ServerSocket socket = new ServerSocket()) {
                socket.bind(new InetSocketAddress("127.0.0.1", port));
                return;
            } catch (IOException e) {
                if (System.nanoTime() > deadline) {
                    throw new AssertionError("port " + port + " was not released by " + after, e);
                }
                Thread.sleep(20);
            }
        }
    }

    private static int portOf(String hostPort) {
        return Integer.parseInt(hostPort.substring(hostPort.lastIndexOf(':') + 1));
    }

    /** The first port of a run of {@code count} that nothing listens on right now. */
    private static int freePortRange(int count) {
        for (int base = 21_000; base < 60_000; base += 41) {
            List<ServerSocket> held = new ArrayList<>();
            boolean free = true;
            try {
                for (int i = 0; i < count && free; i++) {
                    ServerSocket socket = new ServerSocket();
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
                for (ServerSocket socket : held) {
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
    default void clientsAreToldTheAdvertisedHostAndCanReachTheBrokersThere() {
        assumeEndpointsAdvertised();
        BrokerView view = requireBrokerView();

        try (ClusterSession session =
                createBackend().start(threeBrokers(BrokerEndpoints.advertising("127.0.0.1", "localhost")))) {
            assertThat(session.bootstrapEndpoints().addresses())
                    .allSatisfy(address -> assertThat(address).startsWith("localhost:"));
            List<BrokerAddress> seen = view.brokers(session);

            assertThat(seen).as("every broker is discoverable through Metadata").hasSize(3);
            assertThat(seen).extracting(BrokerAddress::host).containsOnly("localhost");
            assertThat(seen).extracting(BrokerAddress::nodeId).containsExactlyInAnyOrder(0, 1, 2);
            assertThat(seen).as("the advertised address is one that accepts connections")
                    .allSatisfy(broker -> assertThat(reachable(broker.host(), broker.port())).isTrue());
        }
    }

    @Test
    default void theAddressesTheSessionReportsAreTheAddressesMetadataAdvertises() {
        assumeEndpointsAdvertised();
        BrokerView view = requireBrokerView();

        try (ClusterSession session =
                createBackend().start(threeBrokers(BrokerEndpoints.advertising("127.0.0.1", "localhost")))) {
            List<String> advertised = new ArrayList<>();
            view.brokers(session).forEach(broker -> advertised.add(broker.hostPort()));

            assertThat(session.bootstrapEndpoints().addresses())
                    .as("what a harness is told to connect to is what a client is told by the brokers")
                    .containsExactlyInAnyOrderElementsOf(advertised);
        }
    }

    @Test
    default void anAdvertisedNameThatIsNotTheBindHostIsWhatTheClientIsToldWhileTheSocketsStayOnTheBindHost() {
        assumeEndpointsAdvertised();
        String advertisedName = "kestrel-advertised.invalid";

        try (ClusterSession session =
                createBackend().start(threeBrokers(BrokerEndpoints.advertising("127.0.0.1", advertisedName)))) {
            List<String> reported = session.bootstrapEndpoints().addresses();

            assertThat(reported).as("the advertised name, never the bind host")
                    .allSatisfy(address -> assertThat(address).startsWith(advertisedName + ":"));
            assertThat(reported).as("the sockets are bound to the bind host at the ports that are advertised")
                    .allSatisfy(address -> assertThat(reachable("127.0.0.1", portOf(address))).isTrue());
        }
    }

    @Test
    default void everyNodeIdKeepsItsAddressForTheLifeOfTheSession() {
        assumeEndpointsAdvertised();
        BrokerView view = requireBrokerView();

        try (ClusterSession session =
                createBackend().start(threeBrokers(BrokerEndpoints.advertising("127.0.0.1", "localhost")))) {
            java.util.Map<Integer, String> first = addressesByNode(view.brokers(session));
            for (int read = 0; read < 3; read++) {
                assertThat(addressesByNode(view.brokers(session)))
                        .as("read %d of the brokers", read + 2)
                        .isEqualTo(first);
            }
            assertThat(first).as("three brokers at three distinct addresses").hasSize(3);
            assertThat(first.values()).doesNotHaveDuplicates();
        }
    }

    private static java.util.Map<Integer, String> addressesByNode(List<BrokerAddress> brokers) {
        java.util.Map<Integer, String> byNode = new java.util.TreeMap<>();
        brokers.forEach(broker -> byNode.put(broker.nodeId(), broker.hostPort()));
        return byNode;
    }

    @Test
    default void pinnedPortsMapEveryNodeIdToTheSameAddressEveryTime() {
        assumeEndpointsAdvertised();
        BrokerView view = requireBrokerView();
        int base = freePortRange(3);

        try (ClusterSession session = createBackend().start(threeBrokers(BrokerEndpoints.LOOPBACK.pinnedAt(base)))) {
            List<BrokerAddress> seen = view.brokers(session);

            assertThat(seen).hasSize(3);
            assertThat(seen).allSatisfy(broker -> assertThat(broker.port()).isEqualTo(base + broker.nodeId()));
        }
    }

    @Test
    default void unpinnedSessionsNeverShareAPort() {
        assumeEndpointsAdvertised();
        BrokerView view = requireBrokerView();
        BrokerEndpoints endpoints = BrokerEndpoints.advertising("127.0.0.1", "localhost");

        try (ClusterSession first = createBackend().start(threeBrokers(endpoints));
                ClusterSession second = createBackend().start(threeBrokers(endpoints))) {
            List<String> all = new ArrayList<>();
            view.brokers(first).forEach(broker -> all.add(broker.hostPort()));
            view.brokers(second).forEach(broker -> all.add(broker.hostPort()));

            assertThat(all).as("six brokers in two sessions").hasSize(6).doesNotHaveDuplicates();
        }
    }

    @Test
    default void aPortAlreadyInUseFailsTheStartInsteadOfSharingTheCluster() {
        assumeEndpointsAdvertised();
        int base = freePortRange(3);

        try (ClusterSession first = createBackend().start(threeBrokers(BrokerEndpoints.LOOPBACK.pinnedAt(base)))) {
            assertThatThrownBy(() -> createBackend().start(threeBrokers(BrokerEndpoints.LOOPBACK.pinnedAt(base))))
                    .as("a second session on the same pinned ports")
                    .isInstanceOf(BackendError.class);
            assertThat(first.bootstrapEndpoints().addresses())
                    .as("the first session is untouched")
                    .allSatisfy(address -> assertThat(reachable("127.0.0.1", portOf(address))).isTrue());
        }
    }

    @Test
    default void brokersListenOnTheBindHostAndNowhereElse() {
        assumeEndpointsAdvertised();
        BrokerView view = requireBrokerView();
        Assumptions.assumeTrue(
                canBind(ALTERNATE_LOOPBACK),
                ALTERNATE_LOOPBACK + " cannot be bound here, so a bind host distinct from the default cannot be told apart");

        try (ClusterSession session = createBackend().start(
                threeBrokers(BrokerEndpoints.advertising(ALTERNATE_LOOPBACK, ALTERNATE_LOOPBACK)))) {
            // advertised as the bind host, so the client can find the brokers at all
            List<BrokerAddress> seen = view.brokers(session);

            assertThat(seen).hasSize(3);
            assertThat(seen).as("every broker accepts connections on the bind host")
                    .allSatisfy(broker -> assertThat(reachable(ALTERNATE_LOOPBACK, broker.port())).isTrue());
            assertThat(seen).as("and none of them on the default loopback address")
                    .allSatisfy(broker -> assertThat(reachable("127.0.0.1", broker.port())).isFalse());
        }
    }

    @Test
    default void closingASessionReleasesItsPorts() throws Exception {
        assumeEndpointsAdvertised();
        int base = freePortRange(3);

        createBackend().start(threeBrokers(BrokerEndpoints.LOOPBACK.pinnedAt(base))).close();

        for (int i = 0; i < 3; i++) {
            awaitReleased(base + i, "closing the session");
        }
    }

    @Test
    default void aStartThatFailsHalfwayReleasesTheBrokersItHadAlreadyBound() throws Exception {
        assumeEndpointsAdvertised();
        int base = freePortRange(3);

        // The middle port is taken, so the first broker can bind and the second cannot.
        try (ServerSocket held = new ServerSocket()) {
            held.bind(new InetSocketAddress("127.0.0.1", base + 1));

            assertThatThrownBy(() -> createBackend().start(threeBrokers(BrokerEndpoints.LOOPBACK.pinnedAt(base))))
                    .as("a start that cannot get every port")
                    .isInstanceOf(BackendError.class);

            awaitReleased(base, "the failed start");
            awaitReleased(base + 2, "the failed start");
        }
    }

    @Test
    default void aBackendThatDoesNotAdvertiseEndpointsRefusesAScenarioThatNeedsThem() {
        Assumptions.assumeFalse(
                createBackend().capabilities().supports(CoreCapabilities.CLUSTER_ENDPOINTS),
                "this backend advertises endpoints, so the refusal does not apply");

        PreflightResult preflight = createBackend().preflight(
                sampleSpec().withEndpoints(BrokerEndpoints.advertising("127.0.0.1", "localhost")),
                Set.of(new CapabilityRequirement(CoreCapabilities.CLUSTER_ENDPOINTS)));

        assertThat(preflight).as("never silently assumed to be honoured").isInstanceOf(PreflightResult.Unsupported.class);
    }
}
