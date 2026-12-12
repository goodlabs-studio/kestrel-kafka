// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import studio.goodlabs.kafka.kestrel.api.OperationBinding;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;

/**
 * The team's {@link LedgerWriter} wired to KESTREL as an {@link OperationBinding}: it declares what the ledger can do (open and close it, begin, write, commit
 * or abort, read back) and does exactly that when KESTREL asks. It holds no recipe and reports what the ledger really did: the transition it made and the error
 * it saw. The Java client exposes no producer identity, so the binding reports none (an unset identity is not a producer id of zero).
 */
final class LedgerWriterBinding implements OperationBinding {
    /** The defect a lazy ledger has: it begins inside its first write and so performs, and never reports, the begin it was asked for. */
    enum Defect { NONE, BEGINS_LAZILY, COMMITS_WHAT_IT_WAS_TOLD_TO_ABORT }

    private final Defect defect;

    LedgerWriterBinding(Defect defect) { this.defect = defect; }

    @Override public ClientProfile clientProfile() { return ClientProfile.declared("ledger-writer/1", Set.of()); }

    @Override public Capabilities capabilities() {
        return Capabilities.performing(ActorWorkload.Open.class, ActorWorkload.Close.class, ActorWorkload.BeginTransaction.class, ActorWorkload.Produce.class,
                ActorWorkload.EndTransaction.class, ActorWorkload.Readback.class);
    }

    @Override public Session open(ActorWorkload plan, BootstrapEndpoints endpoints, BindingContext context) {
        var identities = new HashMap<String, String>();
        for (var actor : plan.actors()) identities.put(actor.id(), actor.transactionalId());
        return new Run(plan, endpoints.asBootstrapServers(), identities);
    }

    private final class Run implements Session {
        private final ActorWorkload plan;
        private final String topic, bootstrap;
        private final Map<String, String> identities;
        private final Map<String, LedgerWriter> ledgers = new HashMap<>();
        private final List<ClientOperationReport.Receipt> receipts = new ArrayList<>();
        private final List<ActorReadReport.Read> reads = new ArrayList<>();

        Run(ActorWorkload plan, String bootstrap, Map<String, String> identities) { this.plan = plan; this.topic = plan.topic(); this.bootstrap = bootstrap; this.identities = identities; }

        @Override public void execute(ActionId id, ActorWorkload.Action inputs) throws Exception {
            if (inputs instanceof ActorWorkload.Open open) {
                ledgers.put(open.actor(), new LedgerWriter(bootstrap, identities.get(open.actor())));
            } else if (inputs instanceof ActorWorkload.BeginTransaction begin) {
                if (defect == Defect.BEGINS_LAZILY) return; // performed inside the first write, and never reported
                try {
                    ledgers.get(begin.actor()).begin();
                    receipts.add(new ClientOperationReport.Began(id, begin.actor(), Optional.empty(), ""));
                } catch (org.apache.kafka.common.KafkaException refused) {
                    receipts.add(new ClientOperationReport.Began(id, begin.actor(), Optional.empty(), String.valueOf(refused)));
                }
            } else if (inputs instanceof ActorWorkload.Produce produce) {
                var topic = plan.topicOf(produce.topic()); // the topic this send addresses (the primary topic unless the plan names another)
                var acks = new ArrayList<ClientOperationReport.Ack>();
                for (var record : produce.records()) {
                    int partition = ((ActorWorkload.Fixed) record.partition()).partition();
                    try {
                        long offset = ledgers.get(produce.actor()).write(defect == Defect.BEGINS_LAZILY, topic, partition, record.key(), record.value());
                        acks.add(new ClientOperationReport.Ack(topic, partition, offset, record.key(), record.value(), ""));
                    } catch (java.util.concurrent.ExecutionException failed) {
                        acks.add(new ClientOperationReport.Ack(topic, partition, -1, record.key(), record.value(), String.valueOf(failed.getCause())));
                    }
                }
                receipts.add(new ClientOperationReport.Produced(id, produce.actor(), acks));
            } else if (inputs instanceof ActorWorkload.EndTransaction end) {
                boolean commit = end.commit() || defect == Defect.COMMITS_WHAT_IT_WAS_TOLD_TO_ABORT;
                try {
                    if (commit) ledgers.get(end.actor()).commit(); else ledgers.get(end.actor()).abort();
                    receipts.add(new ClientOperationReport.Ended(id, end.actor(), commit, Optional.empty(), ""));
                } catch (org.apache.kafka.common.KafkaException refused) {
                    receipts.add(new ClientOperationReport.Ended(id, end.actor(), commit, Optional.empty(), String.valueOf(refused)));
                }
            } else if (inputs instanceof ActorWorkload.Readback readback) {
                reads.add(new ActorReadReport.Read(id, ActorReadReport.Kind.READBACK, readback.isolation(), 0, readTopic(readback.isolation())));
            } else if (inputs instanceof ActorWorkload.Close close) {
                ledgers.remove(close.actor()).close();
            } else throw new UnsupportedOperationException(inputs.getClass().getSimpleName());
        }

        @Override public List<WorkloadObservations> reports() {
            var reports = new ArrayList<WorkloadObservations>();
            if (!receipts.isEmpty()) reports.add(new ClientOperationReport(receipts));
            if (!reads.isEmpty()) reports.add(new ActorReadReport(reads));
            return reports;
        }

        @Override public void close() {
            ledgers.values().forEach(LedgerWriter::close);
            ledgers.clear();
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
