// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package example.consumer.workflows;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.authoring.Faults;
import studio.goodlabs.kafka.kestrel.api.authoring.Selectors;
import studio.goodlabs.kafka.kestrel.application.port.in.ClusterHandle;
import studio.goodlabs.kafka.kestrel.application.port.in.ConnectionRuleHandle;
import studio.goodlabs.kafka.kestrel.application.port.in.FaultLifecycle.Scope;
import studio.goodlabs.kafka.kestrel.application.port.in.FaultWait;
import studio.goodlabs.kafka.kestrel.application.port.in.FinishedTrace;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterRequest;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason;
import studio.goodlabs.kafka.kestrel.domain.event.HoldCause;
import studio.goodlabs.kafka.kestrel.domain.event.HoldState;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule;
import studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule.ConnectionAction;
import studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule.ConnectionSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;

/**
 * Workflow W10, imperative control: a test that drives its own system under test arms faults through the tracked lifecycle
 * ({@code cluster.faults()}), awaits what it armed with the handles' own bounded waits, cleans up by scope with a report that names
 * what is left, and finishes with the evidence. The raw port is the explicit SPI and is not tracked. Runs from the published artifacts
 * only, against the packaged sidecar and an unmodified Kafka client; nothing waits on the clock, every wait is on a recorded event.
 */
@Timeout(300)
class ImperativeClusterWorkflowTest {

    private static final Duration BOUND = Duration.ofSeconds(60);
    private static final ClusterSpecification SPEC =
            new ClusterSpecification(1, List.of(new TopicSpec("orders", 1)), KafkaTarget.of(3, 7));

    private static Kestrel kestrel(Path cache) {
        return Kestrel.builder().defaultTarget(new ExecutionTarget("kfake", Map.of("cache-dir", cache.toString()))).build();
    }

    private static ClusterRequest requiring(ClusterRequest request, FaultRule... rules) {
        for (FaultRule rule : rules) {
            request = request.requiring(rule.requiredCapabilities().toArray(CapabilityId[]::new));
        }
        return request.requiring(CoreCapabilities.OBSERVATION, ObservationCapabilities.FAULT_APPLIED,
                ObservationCapabilities.RULE_MATCHED, ObservationCapabilities.RULE_ARMED, ObservationCapabilities.REQUEST_OBSERVED);
    }

    private static Properties client(ClusterHandle cluster) {
        var config = new Properties();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, cluster.bootstrapEndpoints().asBootstrapServers());
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.RETRIES_CONFIG, 5);
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, false);
        config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 10_000);
        config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 30_000);
        config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 10_000);
        return config;
    }

    @Test
    void aTrackedFaultIsArmedAwaitedAndCleanedUp(@TempDir Path cache) throws Exception {
        FaultRule rule = Faults.failBeforeApply(new RuleId("first-produce"), Selectors.produce("orders", 0).build(),
                KnownKafkaIds.NOT_LEADER_OR_FOLLOWER);
        ConnectionRule refuse = new ConnectionRule(new RuleId("refuse-next"), ConnectionSelector.next(1), new ConnectionAction.Refuse());
        var request = requiring(ClusterRequest.of(SPEC), rule).requiring(refuse.required().toArray(CapabilityId[]::new))
                .requiring(ObservationCapabilities.CONNECTION_CLOSED);
        try (var kestrel = kestrel(cache); ClusterHandle cluster = kestrel.clusters().open(request)) {
            var fault = cluster.faults().arm(rule);
            try (var producer = new KafkaProducer<String, String>(client(cluster))) {
                var ack = producer.send(new ProducerRecord<>("orders", 0, null, "order-1")).get(30, TimeUnit.SECONDS);
                assertThat(ack.offset()).isZero();
            }
            // Awaited on the rule's own recorded event, never on the clock.
            assertThat(fault.waitFired(BOUND)).isInstanceOf(FaultWait.Fired.class);
            assertThat(fault.applied()).isEqualTo(1);

            // The connection rule is the other family: its own handle, its own scope, and a refusal is the only thing it ever records.
            ConnectionRuleHandle connection = cluster.faults().arm(refuse);
            try (var socket = new Socket()) {
                var first = cluster.bootstrapEndpoints().addresses().get(0);
                socket.connect(new InetSocketAddress(first.substring(0, first.lastIndexOf(':')),
                        Integer.parseInt(first.substring(first.lastIndexOf(':') + 1))), 10_000);
            }
            assertThat(connection.waitRefused(BOUND)).isInstanceOfSatisfying(FaultWait.Fired.class, wait ->
                    assertThat(wait.event()).isInstanceOfSatisfying(ScenarioEvent.ConnectionClosed.class,
                            closed -> assertThat(closed.reason()).isEqualTo(ConnectionCloseReason.REFUSED)));
            assertThat(cluster.faults().armed(Scope.REQUEST_RULES)).containsExactly(rule.id());
            assertThat(cluster.faults().armed(Scope.CONNECTION_RULES)).containsExactly(refuse.id());

            // A scope covers one family; only ALL says that nothing armed through the lifecycle is left.
            var requestsOnly = cluster.faults().disarmAll(Scope.REQUEST_RULES);
            assertThat(requestsOnly.clean()).isTrue();
            assertThat(requestsOnly.disarmed()).containsExactly(rule.id());
            assertThat(cluster.faults().armed()).containsExactly(refuse.id());
            var everything = cluster.faults().disarmAll(Scope.ALL);
            assertThat(everything.clean()).isTrue();
            assertThat(everything.disarmed()).containsExactly(refuse.id());
            assertThat(cluster.faults().armed()).isEmpty();
            assertThat(connection.state()).isEqualTo(ConnectionRuleHandle.State.DISARMED);

            var finished = cluster.finish();
            assertThat(finished).isInstanceOf(FinishedTrace.Complete.class);
            assertThat(((FinishedTrace.Complete) finished).trace().events().stream().filter(ScenarioEvent.FaultApplied.class::isInstance)
                    .map(ScenarioEvent.FaultApplied.class::cast).filter(event -> event.ruleId().equals(rule.id())).count())
                    .as("the fault was applied once, and the finished trace can say so").isEqualTo(1L);
        }
    }

    @Test
    void aRuleArmedThroughTheRawSpiIsNotTrackedAndIsNeverReportedAsCleanedUp(@TempDir Path cache) throws Exception {
        FaultRule raw = Faults.failBeforeApply(new RuleId("raw-rule"), Selectors.produce("orders", 0).build(),
                KnownKafkaIds.NOT_LEADER_OR_FOLLOWER);
        try (var kestrel = kestrel(cache); ClusterHandle cluster = kestrel.clusters().open(requiring(ClusterRequest.of(SPEC), raw))) {
            cluster.spi().rawFaults().arm(raw);

            assertThat(cluster.faults().armed()).as("the ledger knows only what the lifecycle armed").isEmpty();
            assertThat(cluster.faults().disarmAll().clean()).as("and its clean report says nothing about the raw rule").isTrue();
            // The caller owns what it armed through the SPI.
            cluster.spi().rawFaults().disarm(raw.id());
            assertThatThrownBy(() -> cluster.spi().rawFaults().disarm(raw.id()))
                    .as("a rule that is not armed is not found, never a silent success")
                    .isInstanceOf(studio.goodlabs.kafka.kestrel.application.port.out.BackendError.NotFound.class);
        }
    }

    @Test
    void aHeldRequestIsReleasedThroughItsHandleWithAnExplicitOutcome(@TempDir Path cache) throws Exception {
        FaultRule hold = Faults.holdRequest(new RuleId("hold-first-produce"), Selectors.produce("orders", 0).build());
        var request = requiring(ClusterRequest.of(SPEC), hold).requiring(ObservationCapabilities.REQUEST_HOLD_RESOLVED);
        try (var kestrel = kestrel(cache); ClusterHandle cluster = kestrel.clusters().open(request)) {
            var rule = cluster.faults().arm(hold);
            try (var producer = new KafkaProducer<String, String>(client(cluster))) {
                var sent = producer.send(new ProducerRecord<>("orders", 0, null, "order-1"));

                var held = cluster.faults().awaitHeld(rule, BOUND).orElseThrow(() -> new AssertionError("nothing was held within the bound"));
                assertThat(held.rule()).isEqualTo(hold.id());
                assertThat(sent.isDone()).as("a held request has had no effect and has no answer").isFalse();

                var outcome = held.release();
                assertThat(outcome.state()).isEqualTo(HoldState.RELEASED);
                assertThat(outcome.cause()).isEqualTo(HoldCause.RELEASE_REQUESTED);
                assertThat(outcome.request()).isEqualTo(held.request());
                assertThat(held.release()).as("repeatable: the same established outcome").isEqualTo(outcome);
                assertThat(held.waitResolved(BOUND)).isInstanceOf(FaultWait.Fired.class);
                assertThat(sent.get(30, TimeUnit.SECONDS).offset()).as("released, the request is processed").isZero();
            }
        }
    }

    @Test
    void disarmingTheRuleNeverReleasesAHoldAndItsHandleRefusesToReleaseAfterIt(@TempDir Path cache) throws Exception {
        FaultRule hold = Faults.holdRequest(new RuleId("hold-first-produce"), Selectors.produce("orders", 0).build());
        var request = requiring(ClusterRequest.of(SPEC), hold).requiring(ObservationCapabilities.REQUEST_HOLD_RESOLVED);
        try (var kestrel = kestrel(cache); ClusterHandle cluster = kestrel.clusters().open(request)) {
            var rule = cluster.faults().arm(hold);
            var producer = new KafkaProducer<String, String>(client(cluster));
            try {
                var sent = producer.send(new ProducerRecord<>("orders", 0, null, "order-1"));
                var held = cluster.faults().awaitHeld(rule, BOUND).orElseThrow(() -> new AssertionError("nothing was held within the bound"));

                rule.disarm();

                assertThat(sent.isDone()).as("disarming a rule never releases what it holds").isFalse();
                assertThatThrownBy(held::release).as("a release goes through the arming that holds").isInstanceOf(IllegalStateException.class);
            } finally {
                // The hold is not released by anything here: it ends with the client's connection or the cluster's close, which discards it.
                producer.close(Duration.ZERO);
            }
        }
    }
}
