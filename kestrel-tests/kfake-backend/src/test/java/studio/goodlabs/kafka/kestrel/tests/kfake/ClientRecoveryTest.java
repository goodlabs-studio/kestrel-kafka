// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.GrpcClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.contract.BrokerLifecycleContract;
import studio.goodlabs.kafka.kestrel.contract.ObservationProbe;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;

/**
 * What a client does when the membership of the cluster changes under it (#94): an unmodified Apache Kafka
 * producer and consumer that are in the middle of working keep working, and nothing the producer was told was
 * stored is missing from the log. The broker lifecycle contract proves what a client can read after the change;
 * this proves that it recovers and resumes useful work.
 *
 * <p>Synchronisation is by what the clients have done, never by sleeping: the change is made once both have made
 * progress, and the run only goes on once records <em>sent after the change</em> have been acknowledged and read.
 * The timeout is the bound on failure, not the means of waiting. kfake reassigns every partition leader on every
 * change (ADR-0011), so nothing here depends on a leader staying put: the topic has a partition per broker and
 * the producer writes to all of them.
 */
class ClientRecoveryTest {

    private static final String TOPIC = "recovery-topic";
    private static final int PARTITIONS = 6;
    private static final int BROKERS = 3;

    /** Records that must be acknowledged, and read, before the change and then after it. */
    private static final int PROGRESS = 100;

    private static final Duration BOUND = Duration.ofSeconds(60);

    private static final ClusterSpecification SPEC =
            new ClusterSpecification(BROKERS, List.of(new TopicSpec(TOPIC, PARTITIONS)), KafkaTarget.of(3, 7));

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
    void aProducerAndAConsumerKeepWorkingWhenABrokerIsAdded() throws Exception {
        try (ClusterSession session = GrpcClusterBackend.connect(sidecar.channel()).start(SPEC);
                Workload workload = new Workload(session)) {
            workload.awaitProgress(PROGRESS, "before the broker was added");

            session.mutations().execute(ClusterMutation.AddBroker.next());
            workload.markTheChange();
            assertThat(brokers(session)).as("the broker is part of the cluster").hasSize(BROKERS + 1);

            workload.awaitProgressSinceTheChange(PROGRESS, "after a broker was added");
            workload.finish(session);
        }
    }

    @Test
    void aProducerAndAConsumerKeepWorkingWhenABrokerTheyAreConnectedToIsRemoved() throws Exception {
        try (ClusterSession session = GrpcClusterBackend.connect(sidecar.channel()).start(SPEC)) {
            // A broker that leads a partition the producer is writing to, so the client holds a connection to
            // it and is using it; never the controller, which kfake cannot replace (ADR-0011). The placement is
            // set before the clients connect, because kfake's own is random.
            int removed = placeALeaderOffTheController(session);
            try (Workload workload = new Workload(session)) {
                removalIsSurvived(session, workload, removed);
            }
        }
    }

    private void removalIsSurvived(ClusterSession session, Workload workload, int removed) throws Exception {
        workload.awaitProgress(PROGRESS, "before the broker was removed");

        ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());
        session.mutations().execute(new ClusterMutation.RemoveBroker(new BrokerId(removed)));
        workload.markTheChange();

        assertThat(brokers(session)).as("the broker is gone for clients").doesNotContain(removed).hasSize(BROKERS - 1);
        assertThat(probe.awaitFirst(
                        ScenarioEvent.ConnectionClosed.class,
                        c -> c.reason() == ConnectionCloseReason.BROKER_REMOVED,
                        BOUND))
                .as("the connections of the removed broker were ended (observation error: %s)", probe.error())
                .isPresent();

        workload.awaitProgressSinceTheChange(PROGRESS, "after broker " + removed + " was removed");
        workload.finish(session);
    }

    // --- the cluster as a client sees it -------------------------------------------------------------------

    private static Properties clientConfig(ClusterSession session) {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, KafkaTraffic.bootstrap(session));
        return config;
    }

    private static Set<Integer> brokers(ClusterSession session) {
        return new KafkaTraffic(sidecar).membership(session).brokers();
    }

    /**
     * Makes a broker other than the controller the leader of partition 0 and returns it. kfake gives every
     * partition a random leader, so whether any partition is led by a broker other than the controller is
     * chance (none is with probability (1/brokers)^partitions); the precondition of the removal is therefore
     * set with the cluster's own mutation instead of hoped for, and then checked as a client sees it.
     */
    private static int placeALeaderOffTheController(ClusterSession session) throws Exception {
        BrokerLifecycleContract.Membership membership = new KafkaTraffic(sidecar).membership(session);
        int target = membership.brokers().stream()
                .filter(id -> id != membership.controller())
                .min(Integer::compare)
                .orElseThrow(() -> new AssertionError("the cluster has no broker other than the controller"));
        session.mutations().execute(new ClusterMutation.MoveLeader(
                new studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition(TOPIC, 0), new BrokerId(target)));
        try (Admin admin = Admin.create(clientConfig(session))) {
            TopicDescription topic = admin.describeTopics(List.of(TOPIC))
                    .allTopicNames()
                    .get(15, java.util.concurrent.TimeUnit.SECONDS)
                    .get(TOPIC);
            int leader = topic.partitions().stream()
                    .filter(p -> p.partition() == 0)
                    .findFirst()
                    .orElseThrow(() -> new AssertionError("partition 0 is not described"))
                    .leader()
                    .id();
            assertThat(leader).as("the leader of partition 0 after the move").isEqualTo(target);
        }
        return target;
    }

    // --- the work -------------------------------------------------------------------------------------------

    /**
     * A producer and a consumer running on their own threads for the length of the test. Every record's value
     * is its sequence number, so what was sent, acknowledged and read can be told apart without trusting a client
     * for it.
     */
    private static final class Workload implements AutoCloseable {

        private final KafkaProducer<byte[], byte[]> producer;
        private final KafkaConsumer<byte[], byte[]> consumer;
        private final Set<Long> acknowledged = ConcurrentHashMap.newKeySet();
        private final Set<Long> read = ConcurrentHashMap.newKeySet();
        private final List<Throwable> failures = java.util.Collections.synchronizedList(new ArrayList<>());
        private final AtomicLong nextSequence = new AtomicLong();
        private final AtomicLong firstSentAfterTheChange = new AtomicLong(-1);
        private final AtomicBoolean producerRunning = new AtomicBoolean(true);
        private final AtomicBoolean running = new AtomicBoolean(true);
        private final Semaphore inFlight = new Semaphore(50);
        private final Thread producing;
        private final Thread consuming;

        Workload(ClusterSession session) {
            Properties producerConfig = clientConfig(session);
            producerConfig.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
            producerConfig.put(ProducerConfig.ACKS_CONFIG, "all");
            producerConfig.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, 50);
            producerConfig.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000);
            producerConfig.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 30_000);
            producerConfig.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
            producerConfig.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
            producer = new KafkaProducer<>(producerConfig);

            Properties consumerConfig = clientConfig(session);
            consumerConfig.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
            consumerConfig.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
            consumerConfig.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 100);
            consumerConfig.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000);
            consumerConfig.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
            consumer = new KafkaConsumer<>(consumerConfig);
            List<TopicPartition> all = new ArrayList<>();
            for (int p = 0; p < PARTITIONS; p++) {
                all.add(new TopicPartition(TOPIC, p));
            }
            consumer.assign(all);

            producing = new Thread(this::produceUntilStopped, "recovery-producer");
            consuming = new Thread(this::consumeUntilStopped, "recovery-consumer");
            producing.start();
            consuming.start();
        }

        private void produceUntilStopped() {
            while (producerRunning.get()) {
                try {
                    if (!inFlight.tryAcquire(100, java.util.concurrent.TimeUnit.MILLISECONDS)) {
                        continue;
                    }
                    Thread.sleep(1); // a steady load, not a flood of events
                    long sequence = nextSequence.getAndIncrement();
                    byte[] value = ByteBuffer.allocate(Long.BYTES).putLong(sequence).array();
                    producer.send(new ProducerRecord<>(TOPIC, (int) (sequence % PARTITIONS), null, value), (metadata, error) -> {
                        inFlight.release();
                        if (error != null) {
                            failures.add(new AssertionError("record " + sequence + " was not delivered", error));
                        } else {
                            acknowledged.add(sequence);
                        }
                    });
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                } catch (RuntimeException e) {
                    failures.add(e);
                    return;
                }
            }
        }

        private void consumeUntilStopped() {
            try {
                while (running.get()) {
                    for (ConsumerRecord<byte[], byte[]> record : consumer.poll(Duration.ofMillis(100))) {
                        read.add(ByteBuffer.wrap(record.value()).getLong());
                    }
                }
            } catch (RuntimeException e) {
                if (running.get()) {
                    failures.add(e);
                }
            }
        }

        /** Where the change happened, as a sequence number: records from here on were sent after it. */
        void markTheChange() {
            firstSentAfterTheChange.set(nextSequence.get());
        }

        void awaitProgress(int records, String when) throws InterruptedException {
            await(() -> acknowledged.size() >= records && read.size() >= records,
                    () -> "no progress " + when + ": " + describe(),
                    BOUND);
        }

        void awaitProgressSinceTheChange(int records, String when) throws InterruptedException {
            long from = firstSentAfterTheChange.get();
            await(() -> count(acknowledged, from) >= records && count(read, from) >= records,
                    () -> "the clients did not recover " + when + ": " + describe()
                            + ", acknowledged since the change " + count(acknowledged, from)
                            + ", read since the change " + count(read, from),
                    BOUND);
        }

        private static long count(Set<Long> sequences, long from) {
            return sequences.stream().filter(s -> s >= from).count();
        }

        private String describe() {
            return "sent " + nextSequence.get() + ", acknowledged " + acknowledged.size() + ", read " + read.size()
                    + (failures.isEmpty() ? "" : ", failures " + failures);
        }

        private void await(BooleanSupplier done, java.util.function.Supplier<String> message, Duration bound)
                throws InterruptedException {
            long deadline = System.nanoTime() + bound.toNanos();
            while (!done.getAsBoolean()) {
                if (!failures.isEmpty()) {
                    throw new AssertionError("a client failed: " + describe(), failures.get(0));
                }
                if (System.nanoTime() > deadline) {
                    throw new AssertionError(message.get());
                }
                Thread.sleep(20);
            }
        }

        /**
         * Stops the producer, waits until everything it sent is acknowledged and the consumer has read all of it,
         * then reads the log with a fresh consumer: the independent check that nothing acknowledged is missing.
         */
        void finish(ClusterSession session) throws Exception {
            producerRunning.set(false);
            producing.join(BOUND.toMillis());
            assertThat(producing.isAlive()).as("the producer thread stopped, so nothing is sent from here on").isFalse();
            producer.flush();
            long sent = nextSequence.get();
            await(() -> acknowledged.size() + failures.size() >= sent,
                    () -> "records were never acknowledged or failed: " + describe(),
                    BOUND);
            assertThat(failures).as("a send failed even though the client could retry").isEmpty();
            assertThat(acknowledged).as("every record sent was acknowledged").hasSize((int) sent);

            Set<Long> inTheLog = new HashSet<>();
            Map<Long, Integer> copies = new HashMap<>();
            Properties config = clientConfig(session);
            config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
            config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
            try (KafkaConsumer<byte[], byte[]> reader = new KafkaConsumer<>(config)) {
                List<TopicPartition> partitions = new ArrayList<>();
                for (int p = 0; p < PARTITIONS; p++) {
                    partitions.add(new TopicPartition(TOPIC, p));
                }
                reader.assign(partitions);
                reader.seekToBeginning(partitions);
                Map<TopicPartition, Long> ends = reader.endOffsets(partitions);
                long deadline = System.nanoTime() + BOUND.toNanos();
                while (partitions.stream().anyMatch(p -> reader.position(p) < ends.get(p))) {
                    if (System.nanoTime() > deadline) {
                        throw new AssertionError("the log could not be read to its end");
                    }
                    for (ConsumerRecord<byte[], byte[]> record : reader.poll(Duration.ofMillis(200))) {
                        long sequence = ByteBuffer.wrap(record.value()).getLong();
                        inTheLog.add(sequence);
                        copies.merge(sequence, 1, Integer::sum);
                    }
                }
            }
            assertThat(inTheLog).as("every acknowledged record is in the log").containsAll(acknowledged);
            assertThat(copies.values()).as("an idempotent producer's retries never duplicate a record")
                    .allMatch(n -> n == 1);

            await(() -> read.containsAll(acknowledged),
                    () -> "the consumer never read " + missing() + " of the records the log holds",
                    BOUND);
        }

        private int missing() {
            Set<Long> lost = new HashSet<>(acknowledged);
            lost.removeAll(read);
            return lost.size();
        }

        @Override
        public void close() {
            producerRunning.set(false);
            running.set(false);
            consuming.interrupt();
            try {
                producing.join(10_000);
                consuming.join(10_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            producer.close(Duration.ofSeconds(5));
            consumer.close(Duration.ofSeconds(5));
        }
    }
}
