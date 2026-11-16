package studio.goodlabs.kafka.kestrel.domain.cluster;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;

class BrokerEndpointsTest {

    @Test
    void aClusterThatAsksForNothingIsOnLoopbackAndIsTheDefault() {
        ClusterSpecification spec = new ClusterSpecification(1, List.of(), KafkaTarget.of(3, 7));

        assertThat(spec.endpoints()).isEqualTo(BrokerEndpoints.LOOPBACK);
        assertThat(spec.endpoints().isDefault()).isTrue();
    }

    @Test
    void advertisingAnotherHostOrPinningPortsIsNotTheDefault() {
        assertThat(BrokerEndpoints.advertising("0.0.0.0", "host.docker.internal").isDefault()).isFalse();
        assertThat(BrokerEndpoints.LOOPBACK.pinnedAt(19092).isDefault()).isFalse();
    }

    @Test
    void anAdvertisedHostThatIsNotAHostIsRefused() {
        assertThatThrownBy(() -> BrokerEndpoints.advertising("127.0.0.1", "host:9092"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> BrokerEndpoints.advertising("127.0.0.1", "two words"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> BrokerEndpoints.advertising("127.0.0.1", " "))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void aBindHostIsAnAddressNotAName() {
        assertThatThrownBy(() -> BrokerEndpoints.advertising("localhost", "localhost"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> BrokerEndpoints.advertising("256.0.0.1", "x"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(BrokerEndpoints.advertising("::1", "x").bindHost()).isEqualTo("::1");
        assertThat(BrokerEndpoints.advertising("0.0.0.0", "x").bindHost()).isEqualTo("0.0.0.0");
    }

    @Test
    void portsMustFitForEveryBroker() {
        assertThatThrownBy(() -> BrokerEndpoints.LOOPBACK.pinnedAt(0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> BrokerEndpoints.LOOPBACK.pinnedAt(65536)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ClusterSpecification(3, List.of(), KafkaTarget.of(3, 7), BrokerEndpoints.LOOPBACK.pinnedAt(65535)))
                .as("brokers 0..2 would need ports up to 65537")
                .isInstanceOf(IllegalArgumentException.class);
    }
}
