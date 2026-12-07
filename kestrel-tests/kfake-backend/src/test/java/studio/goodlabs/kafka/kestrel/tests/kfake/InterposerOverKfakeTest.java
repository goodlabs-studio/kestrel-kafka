// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.kafka.common.message.ApiVersionsRequestData;
import org.apache.kafka.common.message.RequestHeaderData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ApiMessage;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.ObjectSerializationCache;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.GrpcClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.backends.kafka.RealKafkaBackendProvider;
import studio.goodlabs.kafka.kestrel.backends.kafka.RealKafkaSessions;
import studio.goodlabs.kafka.kestrel.contract.ObservationProbe;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ApiVersionRange;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;

/**
 * The interposer in front of a broker implementation that is not Apache Kafka (RK-01): the kfake sidecar, behind the
 * {@code external} provisioner. It exercises framing, correlation and attribution against a pipeline the interposer was not
 * written beside, with real frames written by the Kafka client's own message classes. It says nothing about the fidelity of
 * kfake or of the interposer to Apache Kafka; the real-Kafka tests do. Docker-free.
 */
class InterposerOverKfakeTest {

    private static SidecarProcess sidecar;

    @BeforeAll
    static void start() {
        sidecar = new SidecarProcess(0);
    }

    @AfterAll
    static void stop() {
        sidecar.close();
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static byte[] apiVersionsFrame(int correlationId) {
        short version = ApiKeys.API_VERSIONS.latestVersion();
        RequestHeaderData header = new RequestHeaderData().setRequestApiKey(ApiKeys.API_VERSIONS.id)
                .setRequestApiVersion(version).setCorrelationId(correlationId).setClientId("interposer-over-kfake");
        ApiVersionsRequestData body = new ApiVersionsRequestData().setClientSoftwareName("test").setClientSoftwareVersion("0");
        ObjectSerializationCache cache = new ObjectSerializationCache();
        short headerVersion = ApiKeys.API_VERSIONS.requestHeaderVersion(version);
        ByteBuffer buffer = ByteBuffer.allocate(((ApiMessage) header).size(cache, headerVersion) + body.size(cache, version));
        ByteBufferAccessor out = new ByteBufferAccessor(buffer);
        header.write(out, cache, headerVersion);
        body.write(out, cache, version);
        byte[] payload = buffer.array();
        ByteBuffer framed = ByteBuffer.allocate(4 + payload.length);
        framed.putInt(payload.length).put(payload);
        return framed.array();
    }

    @Test
    void pipelinedRequestsAreAnsweredInOrderOnTheirOwnCorrelationIdsAndEveryOneIsAttributed() throws Exception {
        try (ClusterSession kfake = GrpcClusterBackend.connect(sidecar.channel())
                        .start(new ClusterSpecification(1, List.of(), KafkaTarget.of(3, 9)));
                ClusterSession session = new RealKafkaBackendProvider().create(Map.of(
                                "bootstrap", kfake.bootstrapEndpoints().addresses().get(0),
                                "witness-bootstrap", kfake.bootstrapEndpoints().addresses().get(0),
                                "kafka-release", "3.9.0",
                                "interposer-port", String.valueOf(freePort())))
                        .start(new ClusterSpecification(1, List.of(), KafkaTarget.of(3, 9)))) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.startOfSession());
            String endpoint = session.bootstrapEndpoints().addresses().get(0);
            int port = Integer.parseInt(endpoint.substring(endpoint.lastIndexOf(':') + 1));

            List<Integer> answered = new ArrayList<>();
            try (Socket socket = new Socket()) {
                socket.connect(new InetSocketAddress("127.0.0.1", port), 5_000);
                socket.setSoTimeout(15_000);
                // five requests in one write, so several are in flight at once
                ByteArrayOutputStream burst = new ByteArrayOutputStream();
                for (int correlation = 100; correlation < 105; correlation++) {
                    burst.write(apiVersionsFrame(correlation));
                }
                socket.getOutputStream().write(burst.toByteArray());
                socket.getOutputStream().flush();
                DataInputStream in = new DataInputStream(socket.getInputStream());
                for (int i = 0; i < 5; i++) {
                    byte[] frame = new byte[in.readInt()];
                    in.readFully(frame);
                    answered.add(ByteBuffer.wrap(frame).getInt(0));
                }
            }

            assertThat(answered).as("answered in the order asked, each on the correlation id it was asked with")
                    .containsExactly(100, 101, 102, 103, 104);
            assertThat(RealKafkaSessions.unattributedRequests(session)).as("every request was decoded").isZero();
            // The client can read the last response before the interposer has recorded writing it, so the recorded
            // sequence at that instant may precede the final ResponseWritten. Wait on the evidence itself (five
            // recorded responses), not on a sequence snapshot; the timeout only bounds a failure.
            assertThat(probe.awaitMatching(
                            events -> events.stream().filter(e -> e instanceof ScenarioEvent.ResponseWritten).count() >= 5,
                            java.time.Duration.ofSeconds(15)))
                    .as("a response was recorded for every request").isTrue();
            List<ScenarioEvent.RequestObserved> requests = probe.events().stream()
                    .filter(e -> e instanceof ScenarioEvent.RequestObserved).map(e -> (ScenarioEvent.RequestObserved) e).toList();
            assertThat(requests).hasSize(5).allSatisfy(r -> assertThat(r.api()).isEqualTo(KafkaApiKey.of(18)));
            assertThat(requests.stream().map(r -> r.connection().orElseThrow()).distinct()).as("one connection carried them all").hasSize(1);
            long written = probe.events().stream().filter(e -> e instanceof ScenarioEvent.ResponseWritten).count();
            assertThat(written).as("a response was recorded for every request").isEqualTo(5);
        }
    }

    @Test
    void theEffectiveProfileOfAnotherBrokerImplementationIsWhatThatBrokerStatesCutToWhatTheInterposerCanRead() throws Exception {
        try (ClusterSession kfake = GrpcClusterBackend.connect(sidecar.channel())
                        .start(new ClusterSpecification(1, List.of(), KafkaTarget.of(3, 9)));
                ClusterSession session = new RealKafkaBackendProvider().create(Map.of(
                                "bootstrap", kfake.bootstrapEndpoints().addresses().get(0),
                                "witness-bootstrap", kfake.bootstrapEndpoints().addresses().get(0),
                                "kafka-release", "3.9.0",
                                "interposer-port", String.valueOf(freePort())))
                        .start(new ClusterSpecification(1, List.of(), KafkaTarget.of(3, 9)))) {
            var profile = session.effectiveCompatibility().orElseThrow().brokers().values().iterator().next();

            assertThat(profile.apis().get(KnownKafkaIds.PRODUCE)).as("kfake states Produce 3 to 11")
                    .isEqualTo(new ApiVersionRange((short) 3, (short) 11));
        }
    }
}
