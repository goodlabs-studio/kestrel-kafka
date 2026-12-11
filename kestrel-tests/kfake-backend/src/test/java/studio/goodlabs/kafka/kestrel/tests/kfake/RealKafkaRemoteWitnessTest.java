// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.stub.MetadataUtils;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.host.HostOptions;
import studio.goodlabs.kafka.kestrel.host.KestrelHost;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
import studio.goodlabs.kafka.kestrel.host.wire.SessionsGrpc;
import studio.goodlabs.kafka.kestrel.conformance.RealKafkaFixture;

/**
 * C218 with the real Kafka backend (ADR-0017, ADR-0021, #299): a remote harness learns the address of the listener no fault
 * reaches from the opened session alone, and reads what Kafka stored through it, independently of the workload's listener and
 * of the backend's own account. Without this a harness could only start its own cluster, or take the backend's word. Opt-in
 * ({@code real-kafka}); it fails, never skips, without Docker.
 */
@Tag("real-kafka")
class RealKafkaRemoteWitnessTest {

    private static final String PRINCIPAL = "real-kafka-witness-principal";

    private static byte[] sha256(String text) throws Exception {
        return MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8));
    }

    private static int port(String hostPort) {
        return Integer.parseInt(hostPort.substring(hostPort.lastIndexOf(':') + 1));
    }

    @Test
    void aRemoteHarnessLearnsTheWitnessAddressFromTheOpenedSessionAndReadsTheLogThroughItIndependentlyOfTheWorkloadListener() throws Exception {
        try (BackendRegistry registry = BackendRegistry.discover();
                KestrelHost host = KestrelHost.start(HostOptions.of(registry, "sha-256:" + HexFormat.of().formatHex(sha256(PRINCIPAL))))) {
            ManagedChannel channel = Grpc.newChannelBuilder(host.address(), InsecureChannelCredentials.create()).build();
            try {
                Metadata headers = new Metadata();
                headers.put(Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER), "Bearer " + PRINCIPAL);
                SessionsGrpc.SessionsBlockingStub sessions =
                        SessionsGrpc.newBlockingStub(channel).withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers));

                RemoteProto.Operation created = sessions.createSession(RemoteProto.CreateSessionRequest.newBuilder()
                        .setIdempotencyKey("witness-1")
                        .setBackend("kafka")
                        .putBackendOptions("provisioner", "managed").putBackendOptions("kafka-image", RealKafkaFixture.IMAGE)
                        .setSpecification(RemoteProto.ClusterSpec.newBuilder().setBrokers(1)
                                .addTopics(RemoteProto.TopicSpec.newBuilder().setName("t").setPartitions(1))
                                .setKafkaRelease(RemoteProto.KafkaRelease.newBuilder().setMajor(3).setMinor(9)))
                        .setSessionCredentialVerifier(RemoteProto.CredentialVerifier.newBuilder()
                                .setAlgorithm("sha-256").setDigest(ByteString.copyFrom(sha256("session-secret"))))
                        .build());
                RemoteProto.Opened opened = created.getCreateSession().getOpened();
                assertThat(created.getState()).as(created.toString()).isEqualTo(RemoteProto.OperationState.SUCCEEDED);

                assertThat(opened.getBootstrapServersList()).hasSize(1);
                assertThat(opened.getWitnessBootstrapServersList()).as("the real backend has a listener no fault reaches").hasSize(1);
                String workload = opened.getBootstrapServers(0);
                String witness = opened.getWitnessBootstrapServers(0);
                assertThat(witness).as("never the workload's address").isNotEqualTo(workload);
                assertThat(port(witness)).isNotEqualTo(port(workload));

                // the workload goes through the interposer; what Kafka stored is read on the witness address the API returned
                Properties producer = new Properties();
                producer.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, workload);
                producer.put(ProducerConfig.ACKS_CONFIG, "all");
                producer.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
                producer.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
                try (KafkaProducer<byte[], byte[]> p = new KafkaProducer<>(producer)) {
                    p.send(new ProducerRecord<>("t", 0, null, "stored".getBytes(StandardCharsets.UTF_8))).get(30, TimeUnit.SECONDS);
                }
                Properties consumer = new Properties();
                consumer.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, witness);
                consumer.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
                consumer.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
                TopicPartition partition = new TopicPartition("t", 0);
                try (KafkaConsumer<byte[], byte[]> c = new KafkaConsumer<>(consumer)) {
                    c.assign(List.of(partition));
                    c.seekToBeginning(List.of(partition));
                    assertThat(c.endOffsets(List.of(partition)).get(partition)).isEqualTo(1L);
                    var records = c.poll(Duration.ofSeconds(10));
                    assertThat(records).hasSize(1);
                    assertThat(new String(records.iterator().next().value(), StandardCharsets.UTF_8)).isEqualTo("stored");
                }

                // closing is the session's own, so it carries the session credential and not the principal's
                Metadata owner = new Metadata();
                owner.put(Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER), "Bearer session-secret");
                SessionsGrpc.newBlockingStub(channel).withInterceptors(MetadataUtils.newAttachHeadersInterceptor(owner)).closeSession(
                        RemoteProto.CloseSessionRequest.newBuilder().setSessionId(opened.getSessionId()).setIdempotencyKey("witness-close").build());
            } finally {
                channel.shutdownNow();
            }
        }
    }
}
