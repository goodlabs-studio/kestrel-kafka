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
        if (witnessAddress.getPort() == request.advertisedClientPort()) {
            throw new IllegalArgumentException("the witness bootstrap " + witness
                    + " is the interposer's own port: a witness must never pass through the fault interposer");
        }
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
