// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package example.consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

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
import studio.goodlabs.kafka.kestrel.application.port.in.ClusterHandle;
import studio.goodlabs.kafka.kestrel.application.port.in.FaultWait;
import studio.goodlabs.kafka.kestrel.application.port.in.FinishedTrace;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.bootstrap.KestrelBootstrap;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterRequest;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;

/** Two progressive imperative consumer examples: no KESTREL-specific Kafka client. */
@Timeout(120)
class FirstClusterTest {
    // --8<-- [start:first-cluster]
    @Test
    void sendsToAnIsolatedCluster(@TempDir Path cache) throws Exception {
        var spec = new ClusterSpecification(1, List.of(new TopicSpec("orders", 1)), KafkaTarget.of(3, 7));
        try (var registry = BackendRegistry.discover()) {
            var opening = KestrelBootstrap.openCluster(registry, "kfake", Map.of("cache-dir", cache.toString()))
                    .open(ClusterRequest.of(spec));
            try (ClusterHandle cluster = opening.opened()
                    .orElseThrow(() -> new AssertionError("cluster did not open: " + opening))) {
                var config = new Properties();
                config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, cluster.bootstrapEndpoints().asBootstrapServers());
                config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
                config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
                config.put(ProducerConfig.ACKS_CONFIG, "all");
                config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000);
                config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 20_000);
                config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 10_000);
                try (var producer = new KafkaProducer<String, String>(config)) {
                    var ack = producer.send(new ProducerRecord<>("orders", 0, null, "order-1"))
                            .get(30, TimeUnit.SECONDS);
                    assertEquals("orders", ack.topic());
                    assertEquals(0, ack.partition());
                    assertEquals(0L, ack.offset());
                }
            }
        }
    }
    // --8<-- [end:first-cluster]

    // --8<-- [start:first-fault]
    @Test
    void recoversFromOneBeforeApplyError(@TempDir Path cache) throws Exception {
        var spec = new ClusterSpecification(1, List.of(new TopicSpec("orders", 1)), KafkaTarget.of(3, 7));
        var rule = new FaultRule(new RuleId("first-produce"),
                RequestSelector.of(KnownKafkaIds.PRODUCE, "orders", 0,
                        new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)),
                RequestPhase.BEFORE_APPLY, new RuleAction.ReturnError(KnownKafkaIds.NOT_LEADER_OR_FOLLOWER));
        var request = ClusterRequest.of(spec)
                .requiring(rule.requiredCapabilities().toArray(CapabilityId[]::new))
                .requiring(CoreCapabilities.OBSERVATION, ObservationCapabilities.FAULT_APPLIED,
                        ObservationCapabilities.RULE_MATCHED, ObservationCapabilities.RULE_ARMED,
                        ObservationCapabilities.REQUEST_OBSERVED);
        try (var registry = BackendRegistry.discover()) {
            var opening = KestrelBootstrap.openCluster(registry, "kfake", Map.of("cache-dir", cache.toString()))
                    .open(request);
            try (ClusterHandle cluster = opening.opened()
                    .orElseThrow(() -> new AssertionError("cluster did not open: " + opening))) {
                try (var fault = cluster.faultLifecycle().arm(rule)) {
                    var config = new Properties();
                    config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, cluster.bootstrapEndpoints().asBootstrapServers());
                    config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
                    config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
                    config.put(ProducerConfig.ACKS_CONFIG, "all");
                    config.put(ProducerConfig.RETRIES_CONFIG, 5);
                    config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, false);
                    config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000);
                    config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 20_000);
                    config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 10_000);
                    try (var producer = new KafkaProducer<String, String>(config)) {
                        var ack = producer.send(new ProducerRecord<>("orders", 0, null, "order-1"))
                                .get(30, TimeUnit.SECONDS);
                        assertEquals(0L, ack.offset());
                    }
                    var fired = assertInstanceOf(FaultWait.Fired.class, fault.waitFired(Duration.ofSeconds(10)));
                    var applied = assertInstanceOf(ScenarioEvent.FaultApplied.class, fired.event());
                    assertEquals(rule.id(), applied.ruleId());
                    assertEquals(RequestPhase.BEFORE_APPLY, applied.phase());
                }
                assertTrue(cluster.faultLifecycle().armed().isEmpty(), "tracked rule must be removed");
                var complete = assertInstanceOf(FinishedTrace.Complete.class, cluster.finish());
                long applications = complete.trace().events().stream()
                        .filter(ScenarioEvent.FaultApplied.class::isInstance)
                        .map(ScenarioEvent.FaultApplied.class::cast)
                        .filter(event -> event.ruleId().equals(rule.id()))
                        .count();
                assertEquals(1L, applications);
            }
        }
    }
    // --8<-- [end:first-fault]
}
