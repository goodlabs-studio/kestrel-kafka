// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.kafka;

import java.net.InetSocketAddress;
import java.util.Map;
import java.util.Set;

/**
 * An operator-managed cluster (ADR-0021). The operator must have configured its client listener to advertise the
 * interposer's address ({@code interposer-advertised-host} and the fixed {@code interposer-port}), and must provide a
 * separate witness listener that does not: the backend cannot check either from outside, so it says so rather than
 * claim it. Nothing is started or stopped here.
 */
final class ExternalBootstrapProvisioner implements KafkaClusterProvisioner {

    static final String NAME = "external";

    /** The options this provisioner reads. */
    static final Set<String> OPTIONS = Set.of("bootstrap", "witness-bootstrap", "broker-id", "kafka-release");

    @Override
    public String name() {
        return NAME;
    }

    @Override
    public Set<String> options() {
        return OPTIONS;
    }

    @Override
    public java.util.Optional<Presentation> presentation(Map<String, String> options) {
        String release = options.get("kafka-release");
        if (release == null || !release.matches("\\d+\\.\\d+(\\.\\d+)?")) {
            return java.util.Optional.empty();
        }
        return java.util.Optional.of(new Presentation(Integer.parseInt(options.getOrDefault("broker-id", "0")), release));
    }

    @Override
    public ProvisionedCluster provision(ProvisioningRequest request) {
        Map<String, String> options = request.options();
        String bootstrap = required(options, "bootstrap");
        String witness = required(options, "witness-bootstrap");
        InetSocketAddress client = address(bootstrap);
        InetSocketAddress witnessAddress = address(witness);
        // The interposer forwards to the client listener: if that is the interposer's own endpoint, every connection it accepts opens
        // another to itself, until threads and sockets run out. It is refused before anything relays.
        if (bindsTo(request.listenHost(), request.advertisedClientPort(), client.getHostString(), client.getPort())
                || sameEndpoint(client.getHostString(), client.getPort(), request.advertisedClientHost(), request.advertisedClientPort())) {
            throw new IllegalArgumentException("the bootstrap " + bootstrap + " is the interposer's own endpoint "
                    + request.advertisedClientHost() + ":" + request.advertisedClientPort()
                    + ": the interposer would forward every connection to itself");
        }
        if (reachesInterposer(request, witnessAddress.getHostString(), witnessAddress.getPort())) {
            throw new IllegalArgumentException("the witness bootstrap " + witness + " is the interposer's own endpoint "
                    + request.advertisedClientHost() + ":" + request.advertisedClientPort()
                    + ": a witness must never pass through the fault interposer");
        }
        verifyWitnessListenerIsSeparate(witness, request);
        int brokerId = Integer.parseInt(options.getOrDefault("broker-id", "0"));
        String release = options.getOrDefault("kafka-release", "unknown");
        return new ProvisionedCluster() {
            @Override
            public InetSocketAddress clientListener() {
                return client;
            }

            @Override
            public String witnessBootstrap() {
                return witness;
            }

            @Override
            public int brokerId() {
                return brokerId;
            }

            @Override
            public String kafkaRelease() {
                return release;
            }

            @Override
            public String effectiveProfile() {
                return "external; bootstrap=" + bootstrap;
            }

            @Override
            public void close() {
                // The operator owns the cluster: nothing was started, so nothing is stopped.
            }
        };
    }

    /**
     * Whether two host and port pairs are the same endpoint: the same port and either the same host name or a host name that
     * resolves to an address the other does. A port alone says nothing (two hosts may use one port), and a name alone does not
     * either (two names can reach one address); an endpoint that cannot be resolved is compared by name only.
     */
    static boolean sameEndpoint(String hostA, int portA, String hostB, int portB) {
        if (portA != portB) {
            return false;
        }
        if (hostA.equalsIgnoreCase(hostB)) {
            return true;
        }
        try {
            java.util.Set<java.net.InetAddress> a = java.util.Set.of(java.net.InetAddress.getAllByName(hostA));
            for (java.net.InetAddress candidate : java.net.InetAddress.getAllByName(hostB)) {
                if (a.contains(candidate)) {
                    return true;
                }
            }
            return false;
        } catch (java.net.UnknownHostException unresolvable) {
            return false;
        }
    }

    /**
     * Whether a connection made to {@code host} and {@code port} arrives at the interposer: it is the endpoint clients are told, or
     * one the interposer listen address accepts (a wildcard listener accepts every address of this machine on its port).
     */
    private static boolean reachesInterposer(ProvisioningRequest request, String host, int port) {
        return sameEndpoint(host, port, request.advertisedClientHost(), request.advertisedClientPort())
                || bindsTo(request.listenHost(), request.advertisedClientPort(), host, port);
    }

    /**
     * Whether an interposer that listens on {@code listenHost} and {@code listenPort} accepts connections made to {@code host} and
     * {@code port}: the same endpoint, or a wildcard listen address and a host of this machine on that port.
     */
    static boolean bindsTo(String listenHost, int listenPort, String host, int port) {
        if (listenPort != port) {
            return false;
        }
        if (sameEndpoint(listenHost, listenPort, host, port)) {
            return true;
        }
        try {
            if (!java.net.InetAddress.getByName(listenHost).isAnyLocalAddress()) {
                return false;
            }
            for (java.net.InetAddress candidate : java.net.InetAddress.getAllByName(host)) {
                if (candidate.isAnyLocalAddress() || candidate.isLoopbackAddress()
                        || java.net.NetworkInterface.getByInetAddress(candidate) != null) {
                    return true;
                }
            }
            return false;
        } catch (java.io.IOException unresolvable) {
            return false;
        }
    }

    /**
     * Reads which brokers the cluster advertises on the witness listener, from the answer to a Metadata request on that listener,
     * without following it. A witness listener that advertises the interposer's address would send every client that bootstrapped on
     * it through the faults after its first answer, so it is refused. A listener that cannot be asked is refused too: a witness whose
     * separation is unknown is not a witness. This reads Kafka's own metadata; it is not a claim about the network between the
     * harness and the cluster.
     */
    private static void verifyWitnessListenerIsSeparate(String witness, ProvisioningRequest request) {
        String advertisedHost = request.advertisedClientHost();
        int advertisedPort = request.advertisedClientPort();
        java.util.List<InetSocketAddress> advertised;
        try {
            advertised = MetadataProbe.advertisedBrokers(witness);
        } catch (java.io.IOException e) {
            throw new IllegalArgumentException("the witness listener " + witness
                    + " could not be asked to check that it is separate from the interposer: " + e.getMessage(), e);
        }
        for (InetSocketAddress node : advertised) {
            if (reachesInterposer(request, node.getHostString(), node.getPort())) {
                throw new IllegalArgumentException("the witness listener " + witness + " advertises the interposer's endpoint "
                        + advertisedHost + ":" + advertisedPort + ": a client that used it would pass through the fault interposer");
            }
        }
    }

    private static String required(Map<String, String> options, String key) {
        String value = options.get(key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("the external provisioner needs the option '" + key + "'");
        }
        return value;
    }

    private static InetSocketAddress address(String hostPort) {
        int colon = hostPort.lastIndexOf(':');
        if (colon < 1) {
            throw new IllegalArgumentException("not a host:port address: " + hostPort);
        }
        return new InetSocketAddress(hostPort.substring(0, colon), Integer.parseInt(hostPort.substring(colon + 1)));
    }
}
