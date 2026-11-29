// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;

/**
 * Whether an external cluster's witness listener is separate from the interposer is decided by endpoint identity and by what the
 * cluster itself advertises there, not by a port number. A port says nothing (two hosts may use one), and a name says nothing (two
 * names can reach one address). Configuration is refused when it is read, before any cluster, container or port exists.
 * Nothing here needs Docker.
 */
class ExternalWitnessTest {

    private static KafkaClusterProvisioner.ProvisioningRequest request(String host, int port, String witness) {
        return new KafkaClusterProvisioner.ProvisioningRequest(host, port,
                Map.of("bootstrap", "127.0.0.1:1", "witness-bootstrap", witness, "kafka-release", "3.9.0"));
    }

    @Test
    void aWitnessThatIsTheInterposersEndpointUnderAnotherNameForTheSameAddressIsRefused() {
        ExternalBootstrapProvisioner provisioner = new ExternalBootstrapProvisioner();

        assertThatThrownBy(() -> provisioner.provision(request("localhost", 29_092, "127.0.0.1:29092")))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("interposer's own endpoint");
        assertThatThrownBy(() -> provisioner.provision(request("127.0.0.1", 29_092, "127.0.0.1:29092")))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("interposer's own endpoint");
    }

    @Test
    void endpointIdentityNeedsTheSamePortAndTheSameHostOrTheSameAddress() {
        assertThat(ExternalBootstrapProvisioner.sameEndpoint("127.0.0.1", 9092, "127.0.0.1", 9092)).isTrue();
        assertThat(ExternalBootstrapProvisioner.sameEndpoint("LOCALHOST", 9092, "localhost", 9092)).as("names compare without case").isTrue();
        assertThat(ExternalBootstrapProvisioner.sameEndpoint("localhost", 9092, "127.0.0.1", 9092)).as("two names, one address").isTrue();
        assertThat(ExternalBootstrapProvisioner.sameEndpoint("127.0.0.1", 9092, "127.0.0.1", 9093)).as("one host, two ports").isFalse();
        assertThat(ExternalBootstrapProvisioner.sameEndpoint("127.0.0.1", 9092, "127.0.0.2", 9092))
                .as("two hosts may use one port: the port alone decides nothing").isFalse();
        assertThat(ExternalBootstrapProvisioner.sameEndpoint("no-such-host.invalid", 9092, "127.0.0.1", 9092))
                .as("a name that does not resolve is compared by name only").isFalse();
    }

    @Test
    void aWitnessListenerThatAdvertisesTheInterposerToItsClientsIsRefusedWhateverItsAddressLooksLike() {
        try (ScriptedBroker cluster = new ScriptedBroker()) {
            int interposerPort = 29_093;
            cluster.advertise(interposerPort);

            assertThatThrownBy(() -> new ExternalBootstrapProvisioner().provision(
                            request("127.0.0.1", interposerPort, "127.0.0.1:" + cluster.port())))
                    .as("its metadata would send a witness through the interposer after the first answer")
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("advertises the interposer's endpoint");
        }
    }

    @Test
    void aWitnessListenerThatAdvertisesItselfIsAccepted() {
        try (ScriptedBroker cluster = new ScriptedBroker()) {
            cluster.advertise(cluster.port());

            ProvisionedCluster provisioned = new ExternalBootstrapProvisioner().provision(
                    request("127.0.0.1", 29_094, "127.0.0.1:" + cluster.port()));

            assertThat(provisioned.witnessBootstrap()).isEqualTo("127.0.0.1:" + cluster.port());
        }
    }

    private static KafkaClusterProvisioner.ProvisioningRequest requestWithUpstream(
            String advertisedHost, int advertisedPort, String listenHost, String bootstrap) {
        return new KafkaClusterProvisioner.ProvisioningRequest(advertisedHost, advertisedPort, listenHost,
                Map.of("bootstrap", bootstrap, "witness-bootstrap", "127.0.0.1:1", "kafka-release", "3.9.0"));
    }

    @Test
    void anUpstreamThatIsTheInterposersOwnEndpointIsRefusedBeforeAnythingRelaysSoItCannotForwardToItself() {
        ExternalBootstrapProvisioner provisioner = new ExternalBootstrapProvisioner();

        assertThatThrownBy(() -> provisioner.provision(requestWithUpstream("127.0.0.1", 29_095, "127.0.0.1", "127.0.0.1:29095")))
                .as("the same host and port").isInstanceOf(IllegalArgumentException.class).hasMessageContaining("forward every connection to itself");
        assertThatThrownBy(() -> provisioner.provision(requestWithUpstream("127.0.0.1", 29_095, "127.0.0.1", "localhost:29095")))
                .as("another name for the same address").isInstanceOf(IllegalArgumentException.class).hasMessageContaining("to itself");
        assertThatThrownBy(() -> provisioner.provision(requestWithUpstream("interposer.example.invalid", 29_095, "0.0.0.0", "127.0.0.1:29095")))
                .as("a wildcard listen address accepts connections made to any address of this machine on that port")
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("to itself");
    }

    @Test
    void anExternalBackendWhoseUpstreamIsItsOwnListenerIsRefusedWhenItStartsAndLeavesItsPortFree() throws Exception {
        int port = freePort();
        ClusterBackend backend = new RealKafkaBackendProvider().create(Map.of(
                "bootstrap", "127.0.0.1:" + port, "witness-bootstrap", "127.0.0.1:1", "kafka-release", "3.9.0", "interposer-port", String.valueOf(port)));

        assertThatThrownBy(() -> backend.start(new ClusterSpecification(1, java.util.List.of(), KafkaTarget.of(3, 9))))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("to itself");

        try (java.net.ServerSocket again = new java.net.ServerSocket(port)) {
            assertThat(again.isBound()).as("the reservation was released by the failed start").isTrue();
        }
    }

    @Test
    void aWitnessListenerAdvertisingAnotherAddressOfAWildcardInterposerOnItsPortIsRefused() {
        try (ScriptedBroker cluster = new ScriptedBroker()) {
            int interposerPort = 29_096;
            cluster.advertise(interposerPort);

            assertThatThrownBy(() -> new ExternalBootstrapProvisioner().provision(new KafkaClusterProvisioner.ProvisioningRequest(
                            "kestrel.example.invalid", interposerPort, "0.0.0.0",
                            Map.of("bootstrap", "10.255.255.1:9092", "witness-bootstrap", "127.0.0.1:" + cluster.port(), "kafka-release", "3.9.0"))))
                    .as("the advertised name is not the metadata address, but the wildcard listener accepts the metadata address")
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("advertises the interposer's endpoint");
        }
    }

    @Test
    void aWitnessBootstrapThatAWildcardInterposerAcceptsIsRefused() {
        assertThatThrownBy(() -> new ExternalBootstrapProvisioner().provision(new KafkaClusterProvisioner.ProvisioningRequest(
                        "kestrel.example.invalid", 29_097, "0.0.0.0",
                        Map.of("bootstrap", "10.255.255.1:9092", "witness-bootstrap", "127.0.0.1:29097", "kafka-release", "3.9.0"))))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("witness bootstrap");
    }

    @Test
    void aWitnessListenerOnAnotherPortIsNotMistakenForAWildcardInterposer() {
        try (ScriptedBroker cluster = new ScriptedBroker()) {
            cluster.advertise(cluster.port());

            ProvisionedCluster provisioned = new ExternalBootstrapProvisioner().provision(new KafkaClusterProvisioner.ProvisioningRequest(
                    "kestrel.example.invalid", 29_098, "0.0.0.0",
                    Map.of("bootstrap", "10.255.255.1:9092", "witness-bootstrap", "127.0.0.1:" + cluster.port(), "kafka-release", "3.9.0")));

            assertThat(provisioned.witnessBootstrap()).isEqualTo("127.0.0.1:" + cluster.port());
        }
    }

    @Test
    void anInterposerAcceptsConnectionsMadeToItsListenEndpointAndNoOthers() {
        assertThat(ExternalBootstrapProvisioner.bindsTo("127.0.0.1", 9092, "127.0.0.1", 9092)).isTrue();
        assertThat(ExternalBootstrapProvisioner.bindsTo("0.0.0.0", 9092, "127.0.0.1", 9092)).as("wildcard and a local address").isTrue();
        assertThat(ExternalBootstrapProvisioner.bindsTo("127.0.0.1", 9092, "127.0.0.1", 9093)).as("another port").isFalse();
        assertThat(ExternalBootstrapProvisioner.bindsTo("127.0.0.1", 9092, "127.0.0.2", 9092)).as("another address, no wildcard").isFalse();
        assertThat(ExternalBootstrapProvisioner.bindsTo("0.0.0.0", 9092, "10.255.255.1", 9092)).as("a wildcard does not reach other machines").isFalse();
    }

    private static int freePort() throws java.io.IOException {
        try (java.net.ServerSocket socket = new java.net.ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    @Test
    void anOptionOutOfItsRangeIsRefusedWhenTheBackendIsCreatedNotWhenItIsFirstUsed() {
        Map<String, String> external = Map.of("bootstrap", "127.0.0.1:1", "witness-bootstrap", "127.0.0.1:2", "interposer-port", "9");
        RealKafkaBackendProvider provider = new RealKafkaBackendProvider();

        for (Map.Entry<String, String> bad : Map.of("event-retention", "0", "startup-timeout", "0", "interposer-port", "70000").entrySet()) {
            java.util.Map<String, String> options = new java.util.HashMap<>(external);
            options.put(bad.getKey(), bad.getValue());
            assertThatThrownBy(() -> provider.create(options)).as(bad.toString())
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining(bad.getKey());
        }
        java.util.Map<String, String> negative = new java.util.HashMap<>(external);
        negative.put("event-retention", "-5");
        assertThatThrownBy(() -> provider.create(negative)).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("event-retention");
        assertThat(provider.create(external)).as("the same configuration with every option in range").isNotNull();
    }
}
