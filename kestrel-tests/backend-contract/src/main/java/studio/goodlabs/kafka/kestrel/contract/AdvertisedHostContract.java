// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;

/**
 * Required of a backend that advertises {@code cluster.mutation.set-advertised-host} (ADR-0015 amendment, "advertised host"):
 * the host a live broker is <em>advertised</em> as changes, and nothing else. Metadata written by hand on the wire is the
 * witness:
 *
 * <ul>
 *   <li>given two brokers, when the host advertised for one is changed, then every answer reports the new host for that broker
 *       and the port it had, the other broker is reported as before, and restoring brings the original back;
 *   <li>the change closes no connection;
 *   <li>a broker the cluster does not have, and an empty host, are errors, never no-ops.
 * </ul>
 */
public interface AdvertisedHostContract extends ObservationFixture {

    CapabilityId SET_ADVERTISED_HOST = new CapabilityId("cluster.mutation.set-advertised-host");

    /** What a backend's test class supplies to read Metadata by hand, and to check a connection opened before the change. */
    default Optional<ResponsePatchContract.PatchTraffic> advertisedHostTraffic() {
        return Optional.empty();
    }

    /** Whether a connection opened before now still serves an ordinary request. */
    default Optional<ApiCeilingContract.ApiVersionsTraffic> advertisedHostLiveness() {
        return Optional.empty();
    }

    private ResponsePatchContract.PatchTraffic requireAdvertisedHostTraffic() {
        return advertisedHostTraffic().orElseThrow(() -> new AssertionError(
                "the backend advertises an advertised-host change but its test class supplies no PatchTraffic to prove it"));
    }

    private static ClusterSpecification twoBrokers() {
        return new ClusterSpecification(2, List.of(new TopicSpec("contract-topic", 1)), KafkaTarget.of(3, 7));
    }

    private static ClusterMutation host(int broker, String host) {
        return new ClusterMutation.SetAdvertisedHost(new BrokerId(broker), Optional.ofNullable(host));
    }

    @Test
    default void anAdvertisedHostChangesWhatIsReportedForOneLiveBrokerAndNothingElse() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(SET_ADVERTISED_HOST), "no advertised-host change is advertised");
        ResponsePatchContract.PatchTraffic traffic = requireAdvertisedHostTraffic();
        try (ClusterSession session = createBackend().start(twoBrokers())) {
            ResponsePatchContract.MetadataAnswer before = traffic.metadata(session, 0);
            assertThat(before.brokers()).as("both brokers are listed").hasSize(2);
            String port = before.brokers().get(1).substring(before.brokers().get(1).lastIndexOf(':') + 1);
            boolean live = advertisedHostLiveness().map(l -> l.liveConnectionStillServes(session)).orElse(true);
            assertThat(live).as("a connection is open before the change").isTrue();

            session.mutations().execute(host(1, "rotated.example"));
            for (int asked = 0; asked < 2; asked++) {
                ResponsePatchContract.MetadataAnswer after = traffic.metadata(session, asked);
                assertThat(after.brokers().get(1)).as("broker %d's answer reports the new host and the port it had", asked)
                        .isEqualTo("rotated.example:" + port);
                assertThat(after.brokers().get(0)).as("the other broker is reported as before").isEqualTo(before.brokers().get(0));
            }
            assertThat(advertisedHostLiveness().map(l -> l.liveConnectionStillServes(session)).orElse(true))
                    .as("the change closes no connection").isTrue();

            session.mutations().execute(host(1, null));
            assertThat(traffic.metadata(session, 0).brokers()).as("restoring brings the original host back")
                    .isEqualTo(before.brokers());
        }
    }

    @Test
    default void aBrokerTheClusterDoesNotHaveOrAnEmptyHostIsAnErrorNeverANoOp() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(SET_ADVERTISED_HOST), "no advertised-host change is advertised");
        try (ClusterSession session = createBackend().start(twoBrokers())) {
            assertThatThrownBy(() -> session.mutations().execute(host(9, "rotated.example")))
                    .as("a broker the cluster does not have").isInstanceOf(BackendError.class);
            assertThatThrownBy(() -> session.mutations().execute(new ClusterMutation.SetAdvertisedHost(new BrokerId(1), Optional.of(""))))
                    .as("an empty host is refused before it reaches the backend").isInstanceOf(IllegalArgumentException.class);
        }
    }
}
