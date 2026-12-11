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
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.host.HostOptions;
import studio.goodlabs.kafka.kestrel.host.KestrelHost;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
import studio.goodlabs.kafka.kestrel.host.wire.ScenariosGrpc;
import studio.goodlabs.kafka.kestrel.conformance.RealKafkaFixture;

/**
 * RK-08: a generic external harness reaches the real Kafka backend through the versioned remote API alone, with nothing
 * specific to it (ADR-0017, ADR-0021). It selects the backend by name and options in the execution target, the host hands
 * back the endpoint the workload must use, the workload (an unmodified Apache Kafka producer, owned by the harness) runs
 * against real Apache Kafka, and the host judges the same kinds of assertions it judges for any backend: a response
 * withheld at {@code BEFORE_SEND} is applied once and the producer's retry is observed.
 *
 * <p>The fault waits and the hold release are the existing {@code WaitFault} and {@code ReleaseHold} of the Faults service;
 * hold events are deliberately outside the closed type vocabulary of {@code Await}, so nothing was added to the schema.
 * Opt-in ({@code real-kafka}); it fails, never skips, without Docker.
 */
@Tag("real-kafka")
class RealKafkaRemoteScenarioTest {

    private static final String PRINCIPAL = "real-kafka-remote-principal";

    private static final String DEFINITION = """
            schema_version: 1
            name: "real-kafka-withheld-acknowledgment-then-retry"
            cluster {
              brokers: 1
              topics { name: "t" partitions: 1 }
              kafka_release { major: 3 minor: 9 }
            }
            steps {
              arm {
                rule {
                  rule_id: "r1"
                  selector { api_key: 0 topic: "t" partition: 0 occurrence: 1 scope: OCCURRENCE_SCOPE_TOPIC_PARTITION }
                  phase: REQUEST_PHASE_BEFORE_SEND
                  action { withhold_response { } }
                }
              }
            }
            assertions { request_observed { api_key: 0 at_least: 2 } }
            assertions { fault_applied { rule_id: "r1" exactly: 1 } }
            deadline_millis: 240000
            steps { start_workload {} }
            steps { await_workload {} }
            external_workload: true
            """;

    private static String verifierText() throws Exception {
        return "sha-256:" + HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(PRINCIPAL.getBytes(StandardCharsets.UTF_8)));
    }

    private static RemoteProto.Run await(ScenariosGrpc.ScenariosBlockingStub scenarios, String runId, Predicate<RemoteProto.Run> done)
            throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(240);
        RemoteProto.Run run;
        do {
            run = scenarios.getRun(RemoteProto.GetRunRequest.newBuilder().setRunId(runId).build());
            if (done.test(run)) {
                return run;
            }
            Thread.sleep(200);
        } while (System.nanoTime() < deadline);
        throw new AssertionError("the run did not reach the awaited state within 240 s: " + run);
    }

    @Test
    void aRemoteHarnessSelectsTheRealKafkaBackendByNameRunsItsOwnWorkloadAndEveryAssertionPasses() throws Exception {
        RemoteProto.ScenarioDefinition.Builder builder = RemoteProto.ScenarioDefinition.newBuilder();
        TextFormat.merge(DEFINITION, builder);
        RemoteProto.ScenarioDefinition definition = builder.build();

        try (BackendRegistry registry = BackendRegistry.discover();
                KestrelHost host = KestrelHost.start(HostOptions.of(registry, verifierText()).withScenarios(true))) {
            assertThat(registry.names()).as("the host offers the real Kafka backend next to the others").contains("kafka", "kfake");
            ManagedChannel channel = Grpc.newChannelBuilder(host.address(), InsecureChannelCredentials.create()).build();
            try {
                Metadata headers = new Metadata();
                headers.put(Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER), "Bearer " + PRINCIPAL);
                ScenariosGrpc.ScenariosBlockingStub scenarios =
                        ScenariosGrpc.newBlockingStub(channel).withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers));

                RemoteProto.Operation created = scenarios.createRun(RemoteProto.CreateRunRequest.newBuilder()
                        .setIdempotencyKey("real-kafka-1").setDefinition(definition).addRequiredFeatures("scenario.workload-contract.v1")
                        .setTarget(RemoteProto.ExecutionTarget.newBuilder().setBackend("kafka").putBackendOptions("provisioner", "managed").putBackendOptions("kafka-image", RealKafkaFixture.IMAGE))
                        .build());
                assertThat(created.getState()).as(created.toString()).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
                String runId = created.getCreateRun().getRunId();
                RemoteProto.Run published = await(scenarios, runId,
                        r -> r.getState() == RemoteProto.RunState.RUN_STATE_RUNNING && r.getBootstrapServersCount() > 0);

                Properties config = new Properties();
                config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, published.getBootstrapServers(0));
                config.put(ProducerConfig.ACKS_CONFIG, "all");
                config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
                config.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, 50);
                config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 2_000);
                config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 30_000);
                config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
                config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
                try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(config)) {
                    long offset = producer.send(new ProducerRecord<>("t", 0, null, "hello".getBytes(StandardCharsets.UTF_8)))
                            .get(Duration.ofSeconds(40).toMillis(), TimeUnit.MILLISECONDS).offset();
                    assertThat(offset).as("the retry of the applied, unacknowledged write is answered with its offset").isZero();
                }
                scenarios.signalRun(RemoteProto.SignalRunRequest.newBuilder().setRunId(runId).addRequiredFeatures("scenario.signals.v1")
                        .setBareCompletion(RemoteProto.BareCompletion.getDefaultInstance()).build());
                RemoteProto.Run terminal = await(scenarios, runId, r -> r.getState() == RemoteProto.RunState.RUN_STATE_TERMINAL);

                assertThat(terminal.getOutcome().getKind()).as(terminal.toString()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_PASSED);
                assertThat(terminal.getOutcome().getAssertionsList()).hasSize(2)
                        .allSatisfy(a -> assertThat(a.getPassed()).as(a.toString()).isTrue());
            } finally {
                channel.shutdownNow();
            }
        }
    }

    private static long brokersRunning() {
        return org.testcontainers.DockerClientFactory.lazyClient().listContainersCmd().exec().stream()
                .filter(c -> c.getImage() != null && c.getImage().startsWith("apache/kafka")).count();
    }

    /** Runs {@code definition} against the real backend and returns the terminal run: what the host decided, not what was hoped. */
    private static RemoteProto.Run runToTerminal(String idempotencyKey, String definitionText) throws Exception {
        RemoteProto.ScenarioDefinition.Builder builder = RemoteProto.ScenarioDefinition.newBuilder();
        TextFormat.merge(definitionText, builder);
        try (BackendRegistry registry = BackendRegistry.discover();
                KestrelHost host = KestrelHost.start(HostOptions.of(registry, verifierText()).withScenarios(true))) {
            ManagedChannel channel = Grpc.newChannelBuilder(host.address(), InsecureChannelCredentials.create()).build();
            try {
                Metadata headers = new Metadata();
                headers.put(Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER), "Bearer " + PRINCIPAL);
                ScenariosGrpc.ScenariosBlockingStub scenarios =
                        ScenariosGrpc.newBlockingStub(channel).withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers));
                RemoteProto.Operation created = scenarios.createRun(RemoteProto.CreateRunRequest.newBuilder()
                        .setIdempotencyKey(idempotencyKey).setDefinition(builder.build()).addRequiredFeatures("scenario.workload-contract.v1")
                        .setTarget(RemoteProto.ExecutionTarget.newBuilder().setBackend("kafka").putBackendOptions("provisioner", "managed").putBackendOptions("kafka-image", RealKafkaFixture.IMAGE))
                        .build());
                assertThat(created.getState()).as(created.toString()).isEqualTo(RemoteProto.OperationState.SUCCEEDED);
                return await(scenarios, created.getCreateRun().getRunId(), r -> r.getState() == RemoteProto.RunState.RUN_STATE_TERMINAL);
            } finally {
                channel.shutdownNow();
            }
        }
    }

    @Test
    void aPhaseTheInterposerCannotHonestlyOfferIsRefusedAsUnsupportedAtPreflightBeforeAnyBrokerStarts() throws Exception {
        // AFTER_APPLY_BEFORE_RESPONSE is not a phase the interposer can offer (ADR-0021): it sees a request before it is forwarded and
        // a genuine response before it is written, and nothing between them. The run ends UNSUPPORTED naming what is lacking.
        long before = brokersRunning();
        String unsupported = DEFINITION.replace("REQUEST_PHASE_BEFORE_SEND", "REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE")
                .replace("action { withhold_response { } }", "action { disconnect_connection { } }");

        RemoteProto.Run run = runToTerminal("real-kafka-after-apply", unsupported);

        assertThat(run.getOutcome().getKind()).as(run.toString()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_UNSUPPORTED);
        assertThat(run.getOutcome().getMissingCapabilityIdsList()).contains("fault.after-apply-before-response.disconnect.api-0");
        assertThat(brokersRunning()).as("nothing was started for a run that cannot run").isEqualTo(before);
    }

    @Test
    void aRecoveryAssertionTheBackendCannotJudgeIsUnsupportedNotPassedOrSkipped() throws Exception {
        // The recovery assertion judges the errors the responses after a fault reported; the real backend does not report them
        // (observation.field.response-written.errors is not advertised), so the host says so instead of judging on less.
        long before = brokersRunning();
        String needsErrors = DEFINITION.replace("deadline_millis: 240000",
                "assertions { recovery { rule_id: \"r1\" api_key: 0 within_millis: 60000 } }\ndeadline_millis: 240000");

        RemoteProto.Run run = runToTerminal("real-kafka-recovery", needsErrors);

        assertThat(run.getOutcome().getKind()).as(run.toString()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_UNSUPPORTED);
        assertThat(run.getOutcome().getMissingCapabilityIdsList()).contains("observation.field.response-written.errors");
        assertThat(brokersRunning()).isEqualTo(before);
    }
}
