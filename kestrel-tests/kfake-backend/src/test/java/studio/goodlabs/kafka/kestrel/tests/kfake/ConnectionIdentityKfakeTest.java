// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.GrpcClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.contract.ObservationProbe;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionId;
import studio.goodlabs.kafka.kestrel.domain.event.EventTrace;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;

/**
 * The real sidecar, an unmodified Kafka client: one client uses more than one connection (its
 * bootstrap connection and its connection to the broker), and the trace tells them apart (#120).
 */
class ConnectionIdentityKfakeTest {

    private static SidecarProcess sidecar;

    @BeforeAll
    static void start() {
        sidecar = new SidecarProcess(0);
    }

    @AfterAll
    static void stop() {
        sidecar.close();
    }

    @Test
    void twoConnectionsOfOneClientAreToldApartAndEachResponseIsOnItsRequestsConnection() {
        try (KafkaTraffic traffic = new KafkaTraffic(sidecar);
                ClusterSession session = GrpcClusterBackend.connect(sidecar.channel()).start(new ClusterSpecification(1, List.of(new TopicSpec("contract-topic", 1)), KafkaTarget.of(3, 7)))) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());

            traffic.sendProducesFromClient(session, 1);
            long boundary = traffic.lastRecordedSequence(session);
            assertThat(probe.awaitSequence(boundary, Duration.ofSeconds(10))).isTrue();
            // The client closed: both of its connections report their close.
            assertThat(probe.awaitMatching(
                            seen -> seen.stream().filter(ScenarioEvent.ConnectionClosed.class::isInstance).count() >= 2,
                            Duration.ofSeconds(10)))
                    .isTrue();

            EventTrace trace = EventTrace.snapshot(probe.events());
            Set<ConnectionId> used = trace.requests().stream()
                    .flatMap(v -> v.request().connection().stream())
                    .collect(Collectors.toSet());

            assertThat(used).as("the client's bootstrap connection and its broker connection").hasSizeGreaterThanOrEqualTo(2);
            trace.requests().stream().filter(v -> v.response().isPresent()).forEach(v ->
                    assertThat(v.response().get().connection()).isEqualTo(v.request().connection()));
            for (ConnectionId connection : used) {
                assertThat(trace.closesOf(connection)).as("one close for %s", connection).hasSize(1);
            }
            List<ConnectionId> closed = probe.events().stream()
                    .filter(ScenarioEvent.ConnectionClosed.class::isInstance)
                    .map(e -> ((ScenarioEvent.ConnectionClosed) e).connection().orElseThrow())
                    .toList();
            assertThat(closed).doesNotHaveDuplicates();
        }
    }
}
