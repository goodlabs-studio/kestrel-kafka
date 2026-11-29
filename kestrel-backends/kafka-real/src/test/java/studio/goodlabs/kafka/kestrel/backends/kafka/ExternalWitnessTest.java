// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;
import org.junit.jupiter.api.Test;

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
