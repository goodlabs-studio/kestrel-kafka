// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package example.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import studio.goodlabs.kafka.kestrel.application.port.in.ClusterHandle;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterRequest;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;

/**
 * What a consumer of the published artifacts can do, and nothing it could not: this project sees only
 * what {@code verifyDistribution} stages. It opens a cluster through the public API, with no executable
 * configured, so the sidecar is the one packaged for this platform, verified and launched by the
 * facade. An unmodified Kafka client runs in another process while a broker is added and another
 * removed under it, and the log is read independently afterwards (ADR-0014, F).
 */
@Timeout(600)
class PackagedClusterTest {

    private static final int BROKERS = 3;
    private static final int PROGRESS = 100;
    private static final Duration BOUND = Duration.ofSeconds(120);

    private static final ClusterRequest REQUEST = ClusterRequest.of(new ClusterSpecification(
                    BROKERS, List.of(new TopicSpec(ClientApp.TOPIC, ClientApp.PARTITIONS)), KafkaTarget.of(3, 7)))
            .requiring(
                    CoreCapabilities.OBSERVATION,
                    new CapabilityId("cluster.mutation.add-broker"),
                    new CapabilityId("cluster.mutation.remove-broker"));

    /**
     * A cache nobody has used, so the executable is always extracted from the sidecar artifact and verified
     * against the checksum the backend artifact embeds; a copy cached by an earlier run could otherwise
     * stand in for an artifact that does not work.
     */
    @TempDir
    Path cache;

    private Kestrel kestrel;

    /** One facade per test, on the packaged sidecar, built when the test first needs it (the cache directory is the test's own). */
    private Kestrel kestrel() {
        if (kestrel == null) {
            kestrel = Kestrel.builder()
                    .defaultTarget(new ExecutionTarget("kfake", Map.of("cache-dir", cache.toString())))
                    .build();
        }
        return kestrel;
    }

    @AfterEach
    void shutDown() {
        if (kestrel != null) {
            kestrel.close();
        }
    }

    private static Set<Long> sidecars() {
        Set<Long> pids = new HashSet<>();
        ProcessHandle.current().children().forEach(child -> {
            if (child.info().command().map(c -> c.contains("kestrel-kfake")).orElse(false)) {
                pids.add(child.pid());
            }
        });
        return pids;
    }

    private ClusterHandle open() {
        return kestrel().clusters().open(REQUEST);
    }

    private static Properties clientConfig(ClusterHandle cluster) {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, cluster.bootstrapEndpoints().asBootstrapServers());
        return config;
    }

    private static Set<Integer> brokers(ClusterHandle cluster) throws Exception {
        try (Admin admin = Admin.create(clientConfig(cluster))) {
            Set<Integer> ids = new HashSet<>();
            admin.describeCluster().nodes().get(30, TimeUnit.SECONDS).forEach(node -> ids.add(node.id()));
            return ids;
        }
    }

    // --- the environment is what a consumer without a toolchain has ---

    @Test
    void theseTestsRunWithoutAGoToolchainOnThePath() {
        assertThatThrownBy(() -> new ProcessBuilder("go", "version").start())
                .as("the build took every directory with a go executable off the PATH")
                .isInstanceOf(IOException.class);
    }

    @Test
    void theBackendTheArtifactsCarryIsDiscoveredByName() {
        assertThat(kestrel().backends()).contains("kfake");
    }

    // --- a cluster from the packaged sidecar ---

    @Test
    void aClusterOpensOnThePackagedSidecarAndStopsWithItsFacade() throws Exception {
        Set<Long> before = sidecars();

        ClusterHandle cluster = open();

        assertThat(brokers(cluster)).hasSize(BROKERS);
        Set<Long> launched = sidecars();
        launched.removeAll(before);
        assertThat(launched).as("the facade launched one sidecar, from the artifact").hasSize(1);

        kestrel().close();

        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (launched.stream().anyMatch(pid -> ProcessHandle.of(pid).map(ProcessHandle::isAlive).orElse(false))) {
            assertThat(System.nanoTime()).as("the sidecar stopped with its facade").isLessThan(deadline);
            Thread.sleep(50);
        }
    }

    // --- the acceptance: a client in another process while the cluster changes under it ---

    @Test
    void aClientInAnotherProcessKeepsWorkingWhileABrokerIsAddedAndAnotherRemoved() throws Exception {
        ClusterHandle cluster = open();
        try (ClientProcess client = new ClientProcess(cluster.bootstrapEndpoints().asBootstrapServers())) {
            client.awaitRunning(BOUND);
            client.await(
                    () -> client.acknowledged().size() >= PROGRESS && client.read().size() >= PROGRESS,
                    () -> "the client made no progress before the cluster changed",
                    BOUND);

            cluster.mutations().execute(ClusterMutation.AddBroker.next());
            long afterAdd = client.mark(BOUND);
            assertThat(brokers(cluster)).as("the broker is part of the cluster").hasSize(BROKERS + 1);
            client.await(
                    () -> client.count(client.acknowledged(), afterAdd) >= PROGRESS
                            && client.count(client.read(), afterAdd) >= PROGRESS,
                    () -> "the client did not recover after a broker was added",
                    BOUND);

            int removed = aNonControllerBrokerThatLeadsAPartition(cluster);
            List<ScenarioEvent> events = new CopyOnWriteArrayList<>();
            cluster.observations().events(ReplayPosition.live()).subscribe(collecting(events));
            cluster.mutations().execute(new ClusterMutation.RemoveBroker(new BrokerId(removed)));
            long afterRemoval = client.mark(BOUND);
            assertThat(brokers(cluster)).as("the broker is gone for clients").doesNotContain(removed).hasSize(BROKERS);
            client.await(
                    () -> events.stream().anyMatch(e -> e instanceof ScenarioEvent.ConnectionClosed closed
                            && closed.reason() == ConnectionCloseReason.BROKER_REMOVED),
                    () -> "the connections of the removed broker were not observed to end",
                    BOUND);
            client.await(
                    () -> client.count(client.acknowledged(), afterRemoval) >= PROGRESS
                            && client.count(client.read(), afterRemoval) >= PROGRESS,
                    () -> "the client did not recover after broker " + removed + " was removed",
                    BOUND);

            long[] sentAndFailed = client.stopProducing(BOUND);
            assertThat(sentAndFailed[1]).as("a send failed even though the client could retry").isZero();
            client.await(
                    () -> client.acknowledged().size() >= sentAndFailed[0],
                    () -> "records were sent but never acknowledged",
                    BOUND);
            assertThat(client.acknowledged()).as("every record sent was acknowledged").hasSize((int) sentAndFailed[0]);

            // The log, read by a consumer that is not the client's: nothing acknowledged is missing or doubled.
            Map<Long, Integer> copies = readTheLog(cluster);
            assertThat(copies.keySet()).as("every acknowledged record is in the log").containsAll(client.acknowledged());
            assertThat(copies.values()).as("an idempotent producer's retries never duplicate a record")
                    .allMatch(n -> n == 1);
            client.await(
                    () -> client.read().containsAll(client.acknowledged()),
                    () -> "the client's consumer did not read every acknowledged record",
                    BOUND);
        }
    }

    private static Flow.Subscriber<ScenarioEvent> collecting(List<ScenarioEvent> into) {
        return new Flow.Subscriber<>() {
            @Override
            public void onSubscribe(Flow.Subscription subscription) {
                subscription.request(Long.MAX_VALUE);
            }

            @Override
            public void onNext(ScenarioEvent event) {
                into.add(event);
            }

            @Override
            public void onError(Throwable error) {
                into.add(null);
            }

            @Override
            public void onComplete() {}
        };
    }

    /** A broker that leads a partition the client writes to, and never the controller, which kfake cannot replace. */
    private static int aNonControllerBrokerThatLeadsAPartition(ClusterHandle cluster) throws Exception {
        try (Admin admin = Admin.create(clientConfig(cluster))) {
            DescribeClusterResult described = admin.describeCluster();
            int controller = described.controller().get(30, TimeUnit.SECONDS).id();
            TopicDescription topic = admin.describeTopics(List.of(ClientApp.TOPIC))
                    .allTopicNames()
                    .get(30, TimeUnit.SECONDS)
                    .get(ClientApp.TOPIC);
            return topic.partitions().stream()
                    .map(p -> p.leader().id())
                    .filter(id -> id != controller)
                    .findFirst()
                    .orElseThrow(() -> new AssertionError("no partition has a leader other than the controller"));
        }
    }

    private static Map<Long, Integer> readTheLog(ClusterHandle cluster) {
        Properties config = clientConfig(cluster);
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        Map<Long, Integer> copies = new HashMap<>();
        try (KafkaConsumer<byte[], byte[]> reader = new KafkaConsumer<>(config)) {
            List<TopicPartition> partitions = new ArrayList<>();
            for (int p = 0; p < ClientApp.PARTITIONS; p++) {
                partitions.add(new TopicPartition(ClientApp.TOPIC, p));
            }
            reader.assign(partitions);
            reader.seekToBeginning(partitions);
            Map<TopicPartition, Long> ends = reader.endOffsets(partitions);
            long deadline = System.nanoTime() + BOUND.toNanos();
            while (partitions.stream().anyMatch(p -> reader.position(p) < ends.get(p))) {
                assertThat(System.nanoTime()).as("the log could be read to its end").isLessThan(deadline);
                for (ConsumerRecord<byte[], byte[]> record : reader.poll(Duration.ofMillis(200))) {
                    copies.merge(ByteBuffer.wrap(record.value()).getLong(), 1, Integer::sum);
                }
            }
        }
        return copies;
    }
}
