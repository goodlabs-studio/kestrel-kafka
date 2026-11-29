// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.TextFormat;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.stub.MetadataUtils;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.HexFormat;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.host.HostOptions;
import studio.goodlabs.kafka.kestrel.host.KestrelHost;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
import studio.goodlabs.kafka.kestrel.host.wire.ScenariosGrpc;

/**
 * The cross-client run (D6-06, S10a follow-up): the scenario in {@code kestrel-tests/remote-go/contracts/cross-client.textproto}
 * is run here by an unmodified Apache Kafka producer and, from the Go suite, by franz-go
 * ({@code conformance/crossclient_test.go}), each against the real host and the real sidecar with an external workload. Both read
 * the same file, add only what is theirs (the sidecar executable), and require the same outcome from the same three assertions.
 * The file is the one place the assertions live; neither test restates them.
 */
class CrossClientScenarioTest {

    private static final String PRINCIPAL = "cross-client-principal";

    private static RemoteProto.ScenarioDefinition sharedScenario() throws Exception {
        String text = Files.readString(Path.of("..", "remote-go", "contracts", "cross-client.textproto"), StandardCharsets.UTF_8);
        RemoteProto.ScenarioDefinition.Builder definition = RemoteProto.ScenarioDefinition.newBuilder();
        TextFormat.merge(text, definition);
        return definition.build();
    }

    private static String verifierText() throws Exception {
        return "sha-256:" + HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(PRINCIPAL.getBytes(StandardCharsets.UTF_8)));
    }

    private static RemoteProto.Run await(ScenariosGrpc.ScenariosBlockingStub scenarios, String runId, Predicate<RemoteProto.Run> done)
            throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        RemoteProto.Run run;
        do {
            run = scenarios.getRun(RemoteProto.GetRunRequest.newBuilder().setRunId(runId).build());
            if (done.test(run)) {
                return run;
            }
            Thread.sleep(100);
        } while (System.nanoTime() < deadline);
        throw new AssertionError("the run did not reach the awaited state within 60 s: " + run);
    }

    @Test
    void anUnmodifiedJavaProducerRunsTheSharedScenarioAndEveryAssertionOfItPasses() throws Exception {
        RemoteProto.ScenarioDefinition definition = sharedScenario();
        assertThat(definition.getAssertionsCount()).as("one step and three assertions, as the Go suite requires").isEqualTo(3);
        assertThat(definition.getStepsCount()).isEqualTo(1);

        try (BackendRegistry registry = BackendRegistry.discover();
                KestrelHost host = KestrelHost.start(HostOptions.of(registry, verifierText()).withScenarios(true))) {
            ManagedChannel channel = Grpc.newChannelBuilder(host.address(), InsecureChannelCredentials.create()).build();
            try {
                Metadata headers = new Metadata();
                headers.put(Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER), "Bearer " + PRINCIPAL);
                ScenariosGrpc.ScenariosBlockingStub scenarios =
                        ScenariosGrpc.newBlockingStub(channel).withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers));

                RemoteProto.Operation created = scenarios.createRun(
                        RemoteProto.CreateRunRequest.newBuilder().setIdempotencyKey("k1").setDefinition(definition)
                                .setTarget(RemoteProto.ExecutionTarget.newBuilder().setBackend("kfake")
                                        .putBackendOptions("executable", System.getProperty("kestrel.sidecar")))
                                .build());
                assertThat(created.getState()).as(created.toString()).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
                String runId = created.getCreateRun().getRunId();
                RemoteProto.Run published = await(scenarios, runId,
                        r -> r.getState() == RemoteProto.RunState.RUN_STATE_RUNNING && r.getBootstrapServersCount() > 0);

                Properties config = new Properties();
                config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, published.getBootstrapServers(0));
                config.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, 50);
                config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000);
                config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 30_000);
                config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
                config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
                try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(config)) {
                    producer.send(new ProducerRecord<>("t", 0, null, "hello".getBytes(StandardCharsets.UTF_8)))
                            .get(Duration.ofSeconds(40).toMillis(), TimeUnit.MILLISECONDS);
                }
                scenarios.signalWorkload(RemoteProto.SignalWorkloadRequest.newBuilder().setRunId(runId).build());
                RemoteProto.Run terminal = await(scenarios, runId, r -> r.getState() == RemoteProto.RunState.RUN_STATE_TERMINAL);

                assertThat(terminal.getOutcome().getKind()).as(terminal.toString()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_PASSED);
                assertThat(terminal.getOutcome().getAssertionsList()).as("the same three assertions were judged").hasSize(3)
                        .allSatisfy(a -> assertThat(a.getPassed()).as(a.toString()).isTrue());
                System.out.println("shared scenario digest " + terminal.getProvenance().getDigest());
            } finally {
                channel.shutdownNow();
            }
        }
    }
}
