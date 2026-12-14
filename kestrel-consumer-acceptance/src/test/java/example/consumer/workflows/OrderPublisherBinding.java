// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package example.consumer.workflows;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import studio.goodlabs.kafka.kestrel.api.OperationBinding;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ControlLaneReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;

// --8<-- [start:product-binding]
/**
 * The reference product binding: the team's {@link OrderPublisher} wired to KESTREL as an {@link OperationBinding}. It declares what it can
 * do (open and close a publisher, publish, wait for acknowledgements, read back) and the one product intervention it can perform, and it
 * does exactly that when KESTREL asks. It holds no recipe: no catalogue identity, no checkpoint name, no record value to expect and no
 * position to read back. What to do and in what order is KESTREL's; what happened is this class's honest report.
 */
final class OrderPublisherBinding implements OperationBinding {
    /** The group the product records its progress in when it flushes. */
    static final String PROGRESS_GROUP = "order-publisher-progress";
    static final String FLUSH_CACHE = "flush-application-cache";
    private final boolean resilient;

    OrderPublisherBinding(boolean resilient) { this.resilient = resilient; }

    @Override public ClientProfile clientProfile() { return ClientProfile.declared("order-publisher/1", Set.of()); }

    @Override public Capabilities capabilities() {
        return Capabilities.performing(ActorWorkload.Open.class, ActorWorkload.Close.class, ActorWorkload.Produce.class, ActorWorkload.QueueProduce.class,
                ActorWorkload.AwaitAcks.class, ActorWorkload.NoAcks.class, ActorWorkload.Readback.class, ActorWorkload.Metadata.class).intervening(FLUSH_CACHE);
    }

    @Override public Session open(ActorWorkload plan, BootstrapEndpoints endpoints, BindingContext context) {
        return new Run(plan, endpoints.asBootstrapServers());
    }

    private final class Run implements Session {
        private final ActorWorkload plan;
        private final String topic, bootstrap;
        private final Map<String, OrderPublisher> publishers = new HashMap<>();
        private record Queued(String topic, int partition, String key, String value, Future<RecordMetadata> acknowledgement) {}

        private final Map<String, List<Queued>> pending = new HashMap<>();
        private final List<ControlLaneReport.Receipt> control = new ArrayList<>();
        private final List<ActorReadReport.Read> reads = new ArrayList<>();
        private final List<ClientOperationReport.Receipt> sends = new ArrayList<>();
        private final Set<String> flushed = new HashSet<>();

        Run(ActorWorkload plan, String bootstrap) { this.plan = plan; this.topic = plan.topic(); this.bootstrap = bootstrap; }

        @Override public void execute(ActionId id, ActorWorkload.Action inputs) throws Exception {
            if (inputs instanceof ActorWorkload.Open open) {
                publishers.put(open.actor(), new OrderPublisher(bootstrap, resilient));
            } else if (inputs instanceof ActorWorkload.Metadata metadata) {
                publishers.get(metadata.actor()).refreshMetadata(topic);
            } else if (inputs instanceof ActorWorkload.Produce produce) {
                var topic = plan.topicOf(produce.topic()); // the topic this send addresses (the primary topic unless the plan names another)
                // The receipt is what the client saw for each record: where it was acknowledged, or the error. It is a claim; the log is the evidence.
                var acks = new ArrayList<ClientOperationReport.Ack>();
                for (var record : produce.records()) {
                    var sent = publishers.get(produce.actor()).publish(topic, partition(record), record.key(), record.value());
                    acks.add(new ClientOperationReport.Ack(topic, partition(record), sent.offset(), record.key(), record.value(), sent.error()));
                }
                sends.add(new ClientOperationReport.Produced(id, produce.actor(), acks));
            } else if (inputs instanceof ActorWorkload.QueueProduce queue) {
                for (var record : queue.records())
                    pending.computeIfAbsent(queue.actor(), actor -> new ArrayList<>()).add(new Queued(plan.topicOf(queue.topic()), partition(record), record.key(), record.value(),
                            publishers.get(queue.actor()).send(plan.topicOf(queue.topic()), partition(record), record.key(), record.value())));
            } else if (inputs instanceof ActorWorkload.NoAcks quiet) {
                // Observe, for the interval, how many of the queued sends the client reports done.
                long started = System.nanoTime();
                Thread.sleep(quiet.durationMillis());
                int completed = (int) pending.getOrDefault(quiet.actor(), List.of()).stream().filter(q -> q.acknowledgement().isDone()).count();
                control.add(new ControlLaneReport.Quiet(id, quiet.actor(), System.nanoTime() - started, completed));
            } else if (inputs instanceof ActorWorkload.AwaitAcks await) {
                var acks = new ArrayList<ClientOperationReport.Ack>();
                for (var queued : pending.getOrDefault(await.actor(), List.of())) {
                    try {
                        acks.add(new ClientOperationReport.Ack(queued.topic(), queued.partition(), queued.acknowledgement().get(await.timeoutMillis(), TimeUnit.MILLISECONDS).offset(), queued.key(), queued.value(), ""));
                    } catch (java.util.concurrent.ExecutionException failed) {
                        acks.add(new ClientOperationReport.Ack(queued.topic(), queued.partition(), -1, queued.key(), queued.value(), String.valueOf(failed.getCause())));
                    }
                }
                pending.remove(await.actor());
                sends.add(new ClientOperationReport.Produced(id, await.actor(), acks));
            } else if (inputs instanceof ActorWorkload.Readback readback) {
                reads.add(new ActorReadReport.Read(id, ActorReadReport.Kind.READBACK, readback.isolation(), 0, readTopic(readback.isolation())));
            } else if (inputs instanceof ActorWorkload.Close close) {
                publishers.remove(close.actor()).close();
            } else throw new UnsupportedOperationException(inputs.getClass().getSimpleName());
        }

        @Override public InterventionReceipt intervene(InterventionContext context) {
            // At most once per run is KESTREL's rule; the run identity makes the product side safe were it ever repeated.
            if (flushed.add(context.runId() + "/" + context.checkpoint())) {
                // The product's effect, observable beside the product: before it forgets what it published it records how far it got as its committed
                // offset in its own consumer group, which a KESTREL witness can read at the pause. A receipt without this proves nothing about the product.
                long published = publishers.values().stream().mapToLong(OrderPublisher::cached).sum();
                commitProgress(published);
                publishers.values().forEach(OrderPublisher::flushCache);
                // The product's own verdict on its own effect: the cache really is empty.
                if (!publishers.values().stream().allMatch(OrderPublisher::cacheIsEmpty)) throw new IllegalStateException("the application cache was not flushed");
            }
            return new InterventionReceipt(context.choice());
        }

        @Override public List<WorkloadObservations> reports() {
            var reports = new ArrayList<WorkloadObservations>();
            if (!sends.isEmpty()) reports.add(new ClientOperationReport(sends));
            if (!reads.isEmpty()) reports.add(new ActorReadReport(reads));
            if (!control.isEmpty()) reports.add(new ControlLaneReport(control));
            return reports;
        }

        @Override public void close() {
            publishers.values().forEach(OrderPublisher::close);
            publishers.clear();
        }

        private static int partition(ActorWorkload.Record record) {
            if (record.partition() instanceof ActorWorkload.Fixed fixed) return fixed.partition();
            throw new UnsupportedOperationException("this publisher addresses a partition by number only");
        }

        /** The application's own record of its progress: committed offsets of its own group, which is how an operator (and a witness) can see it. */
        private void commitProgress(long published) {
            var config = new Properties();
            config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
            config.put(ConsumerConfig.GROUP_ID_CONFIG, PROGRESS_GROUP);
            config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
            config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
            config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
            try (var consumer = new KafkaConsumer<byte[], byte[]>(config)) {
                var partition = new TopicPartition(topic, 0);
                consumer.assign(List.of(partition));
                consumer.commitSync(Map.of(partition, new org.apache.kafka.clients.consumer.OffsetAndMetadata(published)));
            }
        }

        /** What the application's own consumer receives from the start of every partition up to where the log ended when it looked. */
        private List<ActorReadReport.ObservedRecord> readTopic(ReadIsolation isolation) {
            var config = new Properties();
            config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
            config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
            config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
            config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
            config.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, isolation == ReadIsolation.READ_COMMITTED ? "read_committed" : "read_uncommitted");
            var seen = new ArrayList<ActorReadReport.ObservedRecord>();
            try (var consumer = new KafkaConsumer<byte[], byte[]>(config)) {
                var partitions = consumer.partitionsFor(topic).stream().map(p -> new TopicPartition(topic, p.partition())).toList();
                consumer.assign(partitions);
                consumer.seekToBeginning(partitions);
                var ends = consumer.endOffsets(partitions);
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
                while (partitions.stream().anyMatch(p -> consumer.position(p) < ends.get(p)) && System.nanoTime() < deadline)
                    consumer.poll(Duration.ofMillis(200)).forEach(r -> seen.add(new ActorReadReport.ObservedRecord(r.topic(), r.partition(), r.offset(),
                            r.key() == null ? null : new String(r.key(), StandardCharsets.UTF_8), new String(r.value(), StandardCharsets.UTF_8))));
            }
            return seen;
        }
    }
}
// --8<-- [end:product-binding]
