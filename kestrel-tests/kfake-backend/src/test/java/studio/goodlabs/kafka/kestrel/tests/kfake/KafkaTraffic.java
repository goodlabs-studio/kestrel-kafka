// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.util.List;
import java.util.Optional;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.NetworkException;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.contract.BrokerLifecycleContract;
import studio.goodlabs.kafka.kestrel.contract.ClusterMutationContract;
import studio.goodlabs.kafka.kestrel.contract.CoordinatorDiscoveryFaultContract;
import studio.goodlabs.kafka.kestrel.contract.CoordinatorRehashContract;
import studio.goodlabs.kafka.kestrel.contract.EndpointsContract;
import studio.goodlabs.kafka.kestrel.contract.FetchFaultContract;
import studio.goodlabs.kafka.kestrel.contract.GroupStateContract;
import studio.goodlabs.kafka.kestrel.contract.HeartbeatFaultContract;
import studio.goodlabs.kafka.kestrel.contract.InitProducerIdFaultContract;
import studio.goodlabs.kafka.kestrel.contract.ListOffsetsFaultContract;
import studio.goodlabs.kafka.kestrel.contract.OffsetFetchFaultContract;
import studio.goodlabs.kafka.kestrel.contract.ResponsesRecorded;
import studio.goodlabs.kafka.kestrel.contract.TopicIncarnationContract;
import studio.goodlabs.kafka.kestrel.contract.TransactionFaultContract;
import studio.goodlabs.kafka.kestrel.contract.HoldTraffic;
import studio.goodlabs.kafka.kestrel.contract.ObservationTraffic;
import studio.goodlabs.kafka.kestrel.contract.ObservationTraffic.DetailRequest;
import studio.goodlabs.kafka.kestrel.contract.OffsetCommitTraffic;
import studio.goodlabs.kafka.kestrel.contract.StateTraffic;
import studio.goodlabs.kafka.kestrel.contract.TopicsContract;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;

/**
 * Ordinary traffic from an unmodified Apache Kafka client against a session of the kfake backend:
 * what the system under test does, and what the contracts need to cause events and to see effects.
 * One producer per session, so the connection and its metadata requests are made once and a
 * stimulus is just the Produce.
 */
final class KafkaTraffic
        implements ObservationTraffic,
                StateTraffic,
                OffsetCommitTraffic,
                studio.goodlabs.kafka.kestrel.contract.PartialErrorContract.PartialErrorTraffic,
                studio.goodlabs.kafka.kestrel.contract.ResponsePatchContract.PatchTraffic,
                studio.goodlabs.kafka.kestrel.contract.FrameCorruptionContract.CorruptionTraffic,
                HoldTraffic,
                ClusterMutationContract.LeaderView,
                CoordinatorRehashContract.CoordinatorView,
                GroupStateContract.GroupMembershipTraffic,
                CoordinatorDiscoveryFaultContract.CoordinatorDiscoveryTraffic,
                OffsetFetchFaultContract.OffsetFetchTraffic,
                ListOffsetsFaultContract.ListOffsetsTraffic,
                HeartbeatFaultContract.HeartbeatTraffic,
                InitProducerIdFaultContract.InitProducerIdTraffic,
                TransactionFaultContract.TransactionTraffic,
                studio.goodlabs.kafka.kestrel.contract.TransactionVisibilityContract.TransactionVisibilityTraffic,
                studio.goodlabs.kafka.kestrel.contract.TransactionStateContract.TransactionStateTraffic,
                FetchFaultContract.FetchTraffic,
                studio.goodlabs.kafka.kestrel.contract.AdminFaultContract.AdminTraffic,
                studio.goodlabs.kafka.kestrel.contract.ReadHoldContract.ReadHoldTraffic,
                studio.goodlabs.kafka.kestrel.contract.FollowerFetchContract.FollowerView,
                studio.goodlabs.kafka.kestrel.contract.CompactionContract.CompactionTraffic,
                TopicIncarnationContract.PositionedReads,
                EndpointsContract.BrokerView,
                TopicsContract.TopicView,
                BrokerLifecycleContract.MembershipView,
                AutoCloseable {

    /** The sequence of the last event a session recorded, from whichever backend the traffic runs against. */
    private final java.util.function.ToLongFunction<String> lastRecorded;
    private final Map<String, KafkaProducer<byte[], byte[]>> producers = new ConcurrentHashMap<>();
    /** One committing consumer per session and group: its connections and metadata are made once, like the producer's. */
    private final Map<String, KafkaConsumer<byte[], byte[]>> committers = new ConcurrentHashMap<>();
    /** One Admin per session: its connections are made once, so a lookup is just the FindCoordinator it causes. */
    private final Map<String, Admin> discoverers = new ConcurrentHashMap<>();
    /** Consumers that joined a group for a contract and have not left it. */
    private final java.util.Set<KafkaConsumer<byte[], byte[]>> members = ConcurrentHashMap.newKeySet();
    /** One assigned consumer per session and group that only fetches committed offsets: its connections are made once. */
    private final Map<String, KafkaConsumer<byte[], byte[]>> fetchers = new ConcurrentHashMap<>();
    /** One consumer per session that only asks for end offsets. */
    private final Map<String, KafkaConsumer<byte[], byte[]>> listers = new ConcurrentHashMap<>();

    KafkaTraffic(SidecarProcess sidecar) {
        this(sidecar::lastRecordedSequence);
    }

    /** Traffic against a backend that is not the sidecar: {@code lastRecorded} maps a session id to its last recorded sequence. */
    KafkaTraffic(java.util.function.ToLongFunction<String> lastRecorded) {
        this.lastRecorded = lastRecorded;
    }

    /** One keyed record per key, from an unmodified producer that waits for every acknowledgment. */
    @Override
    public void produceKeyed(ClusterSession session, List<String> keys) {
        try (KafkaProducer<byte[], byte[]> producer = producer(session)) {
            for (String key : keys) {
                producer.send(new ProducerRecord<>(
                                "contract-topic", 0, key.getBytes(java.nio.charset.StandardCharsets.UTF_8), "value".getBytes()))
                        .get(15, TimeUnit.SECONDS);
            }
        } catch (ExecutionException | java.util.concurrent.TimeoutException e) {
            throw new AssertionError("the produces did not all succeed", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    /** A consumer of {@code group} that reads exactly {@code records} records and commits its position. */
    @Override
    public void consumeAndCommit(ClusterSession session, String group, int records) {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap(session));
        config.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, records);
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        org.apache.kafka.common.TopicPartition partition = new org.apache.kafka.common.TopicPartition("contract-topic", 0);
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(config)) {
            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));
            int read = 0;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (read < records && System.nanoTime() < deadline) {
                read += consumer.poll(java.time.Duration.ofMillis(300)).count();
            }
            if (read != records) {
                throw new AssertionError("the consumer read " + read + " records, wanted " + records);
            }
            consumer.commitSync();
        }
    }

    /**
     * One {@code commitSync} of an unmodified consumer of {@code group} that is assigned the partition and is not a
     * member of the group. The client retries a retriable error (the coordinator is unavailable or has moved) by
     * itself; an error it does not retry is raised as the exception that carries its code.
     */
    @Override
    public CommitResult commit(ClusterSession session, String group, long offset) {
        org.apache.kafka.common.TopicPartition partition = new org.apache.kafka.common.TopicPartition("contract-topic", 0);
        KafkaConsumer<byte[], byte[]> consumer = committers.computeIfAbsent(session.id().value() + "/" + group, key -> {
            Properties config = new Properties();
            config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap(session));
            config.put(ConsumerConfig.GROUP_ID_CONFIG, group);
            config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
            config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
            config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
            KafkaConsumer<byte[], byte[]> created = new KafkaConsumer<>(config);
            created.assign(List.of(partition));
            return created;
        });
        try {
            consumer.commitSync(
                    Map.of(partition, new org.apache.kafka.clients.consumer.OffsetAndMetadata(offset)),
                    java.time.Duration.ofSeconds(15));
            return CommitResult.ok();
        } catch (org.apache.kafka.common.errors.TimeoutException e) {
            throw new AssertionError("the commit neither succeeded nor failed within its timeout", e);
        } catch (org.apache.kafka.common.errors.RebalanceInProgressException | org.apache.kafka.clients.consumer.CommitFailedException e) {
            // The Java consumer reports ILLEGAL_GENERATION (and its siblings, a member the group forgot, a rebalance) as the commit
            // having failed because the group moved on: that is what a client told 22 can show.
            return CommitResult.error(Errors.ILLEGAL_GENERATION.code());
        } catch (org.apache.kafka.common.KafkaException e) {
            return CommitResult.error(Errors.forException(e).code());
        }
    }

    static String bootstrap(ClusterSession session) {
        return String.join(",", session.bootstrapEndpoints().addresses());
    }

    /** A producer that does not retry on its own: the point is what the client is told. */
    static KafkaProducer<byte[], byte[]> producer(ClusterSession session) {
        return producer(session, "all");
    }

    /** A producer whose {@code acks} the client chose, so what the backend reports can be compared with it. */
    static KafkaProducer<byte[], byte[]> producer(ClusterSession session, String acks) {
        Properties config = new Properties();
        config.put(ProducerConfig.ACKS_CONFIG, acks);
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap(session));
        config.put(ProducerConfig.RETRIES_CONFIG, 0);
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, false);
        config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000);
        config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 6_000);
        config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 10_000);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        return new KafkaProducer<>(config);
    }

    @Override
    public ProduceResult produce(ClusterSession session) {
        KafkaProducer<byte[], byte[]> producer = producers.computeIfAbsent(session.id().value(), id -> producer(session));
        try {
            producer.send(new ProducerRecord<>("contract-topic", 0, null, "value".getBytes())).get(15, TimeUnit.SECONDS);
            return ProduceResult.ok();
        } catch (ExecutionException e) {
            if (e.getCause() instanceof NetworkException) {
                return ProduceResult.disconnected();
            }
            return ProduceResult.error(Errors.forException(e.getCause()).code());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        } catch (java.util.concurrent.TimeoutException e) {
            throw new AssertionError("the produce neither succeeded nor failed within 15s", e);
        }
    }

    /** One Produce written by hand on a raw connection, read exactly as encoded (see {@link NativeProduceProbe}). */
    @Override
    public java.util.OptionalInt nativeProduceErrorCode(ClusterSession session) {
        return NativeProduceProbe.errorCode(session.bootstrapEndpoints().addresses().get(0), "contract-topic", 0);
    }

    @Override
    public studio.goodlabs.kafka.kestrel.contract.ResponsePatchContract.MetadataAnswer metadata(ClusterSession session, int broker) {
        return NativeProduceProbe.metadata(session.bootstrapEndpoints().addresses().get(broker), "contract-topic");
    }

    @Override
    public studio.goodlabs.kafka.kestrel.contract.FrameCorruptionContract.Answer request(ClusterSession session, int api) {
        return NativeProduceProbe.rawAnswer(session.bootstrapEndpoints().addresses().get(0), api, "contract-topic");
    }

    @Override
    public String findCoordinatorEntry(ClusterSession session) {
        return NativePatchProbe.findCoordinatorEntry(session.bootstrapEndpoints().addresses().get(0), studio.goodlabs.kafka.kestrel.contract.ResponsePatchContract.GROUP);
    }

    @Override
    public int findCoordinatorError(ClusterSession session) {
        return NativePatchProbe.findCoordinatorError(session.bootstrapEndpoints().addresses().get(0),
                studio.goodlabs.kafka.kestrel.contract.ResponsePatchContract.GROUP);
    }

    @Override
    public long[] fetchOffsets(ClusterSession session) {
        return NativePatchProbe.fetchOffsets(session.bootstrapEndpoints().addresses().get(0), "contract-topic");
    }

    /**
     * The broker that leads contract-topic-0: a partition is read and written at its leader, and any other broker answers
     * NOT_LEADER_OR_FOLLOWER and no records. Asked of the cluster by a Metadata request of this probe's, so it is used for the
     * Fetch and Produce rows only, where no Metadata rule is armed.
     */
    private static String leaderAddress(ClusterSession session) {
        String address = session.bootstrapEndpoints().addresses().get(0);
        return session.bootstrapEndpoints().addresses().get(
                Integer.parseInt(NativePatchProbe.metadataReported(address, "contract-topic").get("leader")));
    }

    @Override
    public java.util.Map<String, String> reported(ClusterSession session, int api, String topic) {
        String address = session.bootstrapEndpoints().addresses().get(0);
        switch (api) {
            case 3:
                return NativePatchProbe.metadataReported(address, topic);
            case 1:
                return NativePatchProbe.fetchReported(leaderAddress(session), "contract-topic");
            case 0:
                return NativeProduceProbe.produceReported(leaderAddress(session), "contract-topic", 0);
            case 19:
                return NativePatchProbe.createTopicsReported(address, "contract-topic");
            case 60:
                return NativePatchProbe.describeClusterReported(address);
            default:
                throw new AssertionError("no hand-written request for API " + api);
        }
    }

    @Override
    public int produceThrottleMillis(ClusterSession session) {
        return NativeProduceProbe.produceThrottle(session.bootstrapEndpoints().addresses().get(0), "contract-topic", 0);
    }

    @Override
    public java.util.Map<Integer, Integer> produceBoth(ClusterSession session) {
        return NativeProduceProbe.produceCodes(session.bootstrapEndpoints().addresses().get(0), "contract-topic", 0, 1);
    }

    @Override
    public java.util.Map<Integer, Integer> commitBoth(ClusterSession session, String group, long offset0, long offset1) {
        return NativeProduceProbe.commitCodes(session.bootstrapEndpoints().addresses().get(0), "contract-topic", group, offset0, offset1);
    }

    @Override
    public java.util.Map<String, studio.goodlabs.kafka.kestrel.contract.PartialErrorContract.PartialErrorTraffic.GroupEntry> fetchGroups(
            ClusterSession session, List<String> groups) {
        return NativeProduceProbe.offsetFetchGroups(session.bootstrapEndpoints().addresses().get(0), "contract-topic", groups);
    }

    /** An idempotent producer of its own: one producer id and epoch, and sequences that advance from 0. */
    @Override
    public void sendIdempotentProduces(ClusterSession session, int count) {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap(session));
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 1);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(config)) {
            for (int i = 0; i < count; i++) {
                producer.send(new ProducerRecord<>("contract-topic", 0, null, ("v" + i).getBytes())).get(15, TimeUnit.SECONDS);
            }
        } catch (ExecutionException | java.util.concurrent.TimeoutException e) {
            throw new AssertionError("the idempotent produces did not all succeed", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
        long recorded = lastRecorded.applyAsLong(session.id().value());
        if (recorded < 1) {
            throw new AssertionError("nothing was recorded for the idempotent produces");
        }
    }

    private static Properties consumerConfig(ClusterSession session) {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap(session));
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        config.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 100);
        return config;
    }

    /** One consumer polling a partition it was assigned directly: every poll is at least one Fetch. */
    @Override
    public void sendFetches(ClusterSession session, int count) {
        org.apache.kafka.common.TopicPartition partition = new org.apache.kafka.common.TopicPartition("contract-topic", 0);
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(consumerConfig(session))) {
            consumer.assign(List.of(partition));
            for (int i = 0; i < count + 2; i++) {
                consumer.poll(java.time.Duration.ofMillis(300));
            }
        }
        waitForRecordedEvents(session);
    }

    /** A request written by hand, whose answer is read off the wire by the Apache Kafka message classes. */
    @Override
    public studio.goodlabs.kafka.kestrel.domain.event.ResponseErrors askByHand(
            ClusterSession session, studio.goodlabs.kafka.kestrel.contract.ObservationTraffic.HandRequest request) {
        studio.goodlabs.kafka.kestrel.domain.event.ResponseErrors answered =
                NativeAnswerProbe.ask(session.bootstrapEndpoints().addresses().get(0), request);
        waitForRecordedEvents(session);
        return answered;
    }

    /** A request written by hand for its details, on a connection of its own. */
    @Override
    public void sendByHand(ClusterSession session, DetailRequest request) {
        NativeDetailTraffic.send(session.bootstrapEndpoints().addresses().get(0), request);
        waitForRecordedEvents(session);
    }

    /** A consumer that asks for an offset far beyond the end of the log, so the Fetch reports the partition out of range. */
    @Override
    public void fetchBeyondTheEndOfTheLog(ClusterSession session) {
        Properties config = consumerConfig(session);
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
        org.apache.kafka.common.TopicPartition partition = new org.apache.kafka.common.TopicPartition("contract-topic", 0);
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(config)) {
            consumer.assign(List.of(partition));
            consumer.seek(partition, 1_000_000L);
            try {
                consumer.poll(java.time.Duration.ofSeconds(5));
            } catch (org.apache.kafka.clients.consumer.OffsetOutOfRangeException expected) {
                // The broker said so, which is the point.
            }
        }
        waitForRecordedEvents(session);
    }

    /** One Produce with the given {@code acks} from a producer of its own, which is closed (and so flushed) afterwards. */
    @Override
    public void sendProduceWithAcks(ClusterSession session, short acks) {
        try (KafkaProducer<byte[], byte[]> producer = producer(session, String.valueOf(acks))) {
            producer.send(new ProducerRecord<>("contract-topic", 0, null, "value".getBytes())).get(15, TimeUnit.SECONDS);
        } catch (ExecutionException | java.util.concurrent.TimeoutException e) {
            throw new AssertionError("the produce did not succeed", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    /** One Produce whose value is the given number of bytes, from the session's producer. */
    @Override
    public void sendRequestWithPayload(ClusterSession session, int payloadBytes) {
        KafkaProducer<byte[], byte[]> producer = producers.computeIfAbsent(session.id().value(), id -> producer(session));
        try {
            producer.send(new ProducerRecord<>("contract-topic", 0, null, new byte[payloadBytes])).get(15, TimeUnit.SECONDS);
        } catch (ExecutionException | java.util.concurrent.TimeoutException e) {
            throw new AssertionError("the produce did not succeed", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    /** One Produce whose value is random bytes of the given size (a compressor cannot shrink them), and what the client was told. */
    @Override
    public ProduceResult produceWithPayload(ClusterSession session, int payloadBytes) {
        KafkaProducer<byte[], byte[]> producer = producers.computeIfAbsent(session.id().value(), id -> producer(session));
        byte[] value = new byte[payloadBytes];
        new java.util.Random(7).nextBytes(value);
        try {
            producer.send(new ProducerRecord<>("contract-topic", 0, null, value)).get(15, TimeUnit.SECONDS);
            return ProduceResult.ok();
        } catch (ExecutionException e) {
            if (e.getCause() instanceof NetworkException) {
                return ProduceResult.disconnected();
            }
            return ProduceResult.error(Errors.forException(e.getCause()).code());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        } catch (java.util.concurrent.TimeoutException e) {
            throw new AssertionError("the produce neither succeeded nor failed within 15s", e);
        }
    }

    /** A member of the KIP-848 consumer protocol: it heartbeats until it is assigned the partition, then stops. */
    @Override
    public void runConsumerProtocolMember(ClusterSession session, String group) {
        Properties config = consumerConfig(session);
        config.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        config.put("group.protocol", "consumer");
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(config)) {
            consumer.subscribe(List.of("contract-topic"));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (consumer.assignment().isEmpty() && System.nanoTime() < deadline) {
                consumer.poll(java.time.Duration.ofMillis(200));
            }
            if (consumer.assignment().isEmpty()) {
                throw new AssertionError("the consumer-protocol member was never assigned the partition");
            }
            consumer.poll(java.time.Duration.ofMillis(200));
        }
        waitForRecordedEvents(session);
    }

    /** A static member: it joins, is assigned the partition, commits, and stops without leaving. */
    @Override
    public void runStaticGroupMember(ClusterSession session, String group, String instanceId) {
        Properties config = consumerConfig(session);
        config.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        config.put(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, instanceId);
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(config)) {
            consumer.subscribe(List.of("contract-topic"));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (consumer.assignment().isEmpty() && System.nanoTime() < deadline) {
                consumer.poll(java.time.Duration.ofMillis(200));
            }
            if (consumer.assignment().isEmpty()) {
                throw new AssertionError("the static member was never assigned the partition");
            }
            consumer.poll(java.time.Duration.ofMillis(200));
            consumer.commitSync(java.util.Map.of(
                    new org.apache.kafka.common.TopicPartition("contract-topic", 0),
                    new org.apache.kafka.clients.consumer.OffsetAndMetadata(0)));
        }
        waitForRecordedEvents(session);
    }

    private void waitForRecordedEvents(ClusterSession session) {
        if (lastRecorded.applyAsLong(session.id().value()) < 1) {
            throw new AssertionError("nothing was recorded for the stimulus");
        }
    }

    @Override
    public long recordsInLog(ClusterSession session) {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap(session));
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        org.apache.kafka.common.TopicPartition partition = new org.apache.kafka.common.TopicPartition("contract-topic", 0);
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(config)) {
            consumer.assign(List.of(partition));
            return consumer.endOffsets(List.of(partition)).get(partition)
                    - consumer.beginningOffsets(List.of(partition)).get(partition);
        }
    }

    /** A client of its own: a new producer, whose connections nobody else shares, closed when it is done. */
    @Override
    public void sendProducesFromClient(ClusterSession session, int produces) {
        try (KafkaProducer<byte[], byte[]> client = producer(session)) {
            for (int i = 0; i < produces; i++) {
                client.send(new ProducerRecord<>("contract-topic", 0, null, "value".getBytes())).get(15, TimeUnit.SECONDS);
            }
        } catch (ExecutionException | java.util.concurrent.TimeoutException e) {
            throw new AssertionError("the client's produces did not all succeed", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    @Override
    public void closeConnection(ClusterSession session) {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap(session));
        try (Admin admin = Admin.create(config)) {
            admin.describeCluster().nodes().get(15, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException("could not open and close a connection", e);
        }
    }

    @Override
    public long lastRecordedSequence(ClusterSession session) {
        return lastRecorded.applyAsLong(session.id().value());
    }

    @Override
    public void sendRequest(ClusterSession session) {
        produce(session);
    }

    @Override
    public int leaderOf(ClusterSession session, TopicPartition partition) {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap(session));
        try (Admin admin = Admin.create(config)) {
            TopicDescription description =
                    admin.describeTopics(List.of(partition.topic())).allTopicNames().get(15, TimeUnit.SECONDS).get(partition.topic());
            return description.partitions().get(partition.partition()).leader().id();
        } catch (Exception e) {
            throw new IllegalStateException("could not read the leader of " + partition, e);
        }
    }

    @Override
    public CoordinatorDiscoveryFaultContract.Discovery discover(ClusterSession session, String group) {
        Admin admin = discoverers.computeIfAbsent(session.id().value(), key -> {
            Properties config = new Properties();
            config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap(session));
            return Admin.create(config);
        });
        try {
            return CoordinatorDiscoveryFaultContract.Discovery.found(admin.describeConsumerGroups(List.of(group))
                    .describedGroups().get(group).get(30, TimeUnit.SECONDS).coordinator().id());
        } catch (ExecutionException e) {
            return CoordinatorDiscoveryFaultContract.Discovery.error(Errors.forException(e.getCause()).code());
        } catch (InterruptedException | java.util.concurrent.TimeoutException e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw new IllegalStateException("the lookup of the coordinator of " + group + " did not finish", e);
        }
    }

    /** A group member that polls in the background and counts the times it was assigned its partitions. */
    private final class PollingMember implements HeartbeatFaultContract.RebalancingMember {
        private final KafkaConsumer<byte[], byte[]> consumer;
        private final Thread poller;
        private final Object monitor = new Object();
        private int assigned;
        private volatile boolean stop;

        PollingMember(ClusterSession session, String group) {
            Properties config = new Properties();
            config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap(session));
            config.put(ConsumerConfig.GROUP_ID_CONFIG, group);
            config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
            config.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, "300");
            config.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "30000");
            config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
            config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
            consumer = new KafkaConsumer<>(config);
            consumer.subscribe(List.of("contract-topic"), new org.apache.kafka.clients.consumer.ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(java.util.Collection<org.apache.kafka.common.TopicPartition> partitions) {}

                @Override
                public void onPartitionsAssigned(java.util.Collection<org.apache.kafka.common.TopicPartition> partitions) {
                    if (!partitions.isEmpty()) {
                        synchronized (monitor) {
                            assigned++;
                            monitor.notifyAll();
                        }
                    }
                }
            });
            poller = new Thread(() -> {
                while (!stop) {
                    try {
                        consumer.poll(java.time.Duration.ofMillis(100));
                    } catch (RuntimeException e) {
                        if (!stop) {
                            throw e;
                        }
                    }
                }
            }, "kestrel-test-polling-member-" + group);
            poller.setDaemon(true);
            poller.start();
            if (!awaitAssignments(1, java.time.Duration.ofSeconds(60))) {
                close();
                throw new AssertionError("the member of " + group + " was not assigned its partition within 60 seconds");
            }
        }

        @Override
        public boolean awaitAssignments(int times, java.time.Duration bound) {
            long deadline = System.nanoTime() + bound.toNanos();
            synchronized (monitor) {
                while (assigned < times) {
                    long left = deadline - System.nanoTime();
                    if (left <= 0) {
                        return false;
                    }
                    try {
                        TimeUnit.NANOSECONDS.timedWait(monitor, left);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return false;
                    }
                }
                return true;
            }
        }

        @Override
        public int assignments() {
            synchronized (monitor) {
                return assigned;
            }
        }

        @Override
        public void close() {
            stop = true;
            try {
                poller.join(10_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            consumer.close(java.time.Duration.ofSeconds(5));
        }
    }

    @Override
    public void seed(ClusterSession session, int records) {
        List<String> keys = new java.util.ArrayList<>();
        for (int i = 0; i < records; i++) {
            keys.add("seed-" + i);
        }
        produceKeyed(session, keys);
    }

    @Override
    public studio.goodlabs.kafka.kestrel.contract.AdminFaultContract.Outcome run(ClusterSession session, int api) {
        if (api == 72) {
            // Client telemetry is pushed by the client itself and never by a library a test can drive: written by hand.
            int code = NativeAdminProbe.answer(session.bootstrapEndpoints().addresses().get(0), 72, "unused").getAsInt();
            return code == 0
                    ? studio.goodlabs.kafka.kestrel.contract.AdminFaultContract.Outcome.done()
                    : studio.goodlabs.kafka.kestrel.contract.AdminFaultContract.Outcome.error(code);
        }
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap(session));
        config.put(org.apache.kafka.clients.admin.AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "30000");
        config.put(org.apache.kafka.clients.admin.AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "15000");
        try (Admin admin = Admin.create(config)) {
            switch (api) {
                case 19:
                    admin.createTopics(List.of(new org.apache.kafka.clients.admin.NewTopic("admin-contract-topic", 1, (short) 1)))
                            .all().get(40, TimeUnit.SECONDS);
                    break;
                case 20:
                    admin.deleteTopics(List.of("contract-topic")).all().get(40, TimeUnit.SECONDS);
                    break;
                case 37:
                    admin.createPartitions(java.util.Map.of("contract-topic", org.apache.kafka.clients.admin.NewPartitions.increaseTo(2)))
                            .all().get(40, TimeUnit.SECONDS);
                    break;
                default:
                    throw new IllegalArgumentException("no administration operation for api " + api);
            }
            return studio.goodlabs.kafka.kestrel.contract.AdminFaultContract.Outcome.done();
        } catch (java.util.concurrent.ExecutionException e) {
            for (Throwable cause = e; cause != null; cause = cause.getCause()) {
                Errors errors = Errors.forException(cause);
                if (errors != Errors.UNKNOWN_SERVER_ERROR) {
                    return studio.goodlabs.kafka.kestrel.contract.AdminFaultContract.Outcome.error(errors.code());
                }
            }
            if (api == 19 && e.getCause() instanceof NullPointerException && topicExists(config, "admin-contract-topic")) {
                // kfake answers a genuine CreateTopics with a null configs array, which the Apache admin client dereferences
                // after the topic was created: the client throws, the cluster did what was asked. It is the request that
                // counts here, so a created topic is a completed operation.
                return studio.goodlabs.kafka.kestrel.contract.AdminFaultContract.Outcome.done();
            }
            throw new IllegalStateException("the admin client failed in the client", e);
        } catch (InterruptedException | java.util.concurrent.TimeoutException e) {
            throw new IllegalStateException("the admin operation did not finish", e);
        }
    }

    @Override
    public java.util.OptionalInt wireAnswer(ClusterSession session, int api) {
        String topic = api == 19 ? "admin-wire-topic" : "contract-topic";
        return NativeAdminProbe.answer(session.bootstrapEndpoints().addresses().get(0), api, topic);
    }

    @Override
    public int fetchErrorFrom(ClusterSession session, int broker, TopicPartition partition) {
        return NativeProduceProbe.fetchError(
                session.bootstrapEndpoints().addresses().get(broker), partition.topic(), partition.partition());
    }

    @Override
    public void produce(ClusterSession session, String topic, String key, String value) {
        KafkaProducer<byte[], byte[]> producer = producers.computeIfAbsent(session.id().value() + "/keyed", id -> {
            Properties config = new Properties();
            config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap(session));
            config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
            config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
            return new KafkaProducer<>(config);
        });
        try {
            // One send, acknowledged before the next: each record is a batch of its own.
            producer.send(new ProducerRecord<>(topic, 0, key.getBytes(java.nio.charset.StandardCharsets.UTF_8),
                    value.getBytes(java.nio.charset.StandardCharsets.UTF_8))).get(15, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException("could not produce a keyed record", e);
        }
    }

    @Override
    public List<Long> offsetsOnDisk(ClusterSession session, String topic) {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap(session));
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        org.apache.kafka.common.TopicPartition partition = new org.apache.kafka.common.TopicPartition(topic, 0);
        List<Long> offsets = new java.util.ArrayList<>();
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(config)) {
            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            int quiet = 0;
            while (System.nanoTime() < deadline && quiet < 3) {
                var records = consumer.poll(java.time.Duration.ofMillis(300));
                if (records.isEmpty()) {
                    if (!offsets.isEmpty()) {
                        quiet++;
                    }
                    continue;
                }
                quiet = 0;
                records.forEach(r -> offsets.add(r.offset()));
            }
        }
        return offsets;
    }

    @Override
    public studio.goodlabs.kafka.kestrel.contract.ReadHoldContract.PendingRead start(ClusterSession session, int api) {
        return NativeReadProbe.start(session.bootstrapEndpoints().addresses().get(0), api);
    }

    private static boolean topicExists(Properties config, String topic) {
        try (Admin admin = Admin.create(config)) {
            return admin.listTopics().names().get(20, TimeUnit.SECONDS).contains(topic);
        } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException e) {
            throw new IllegalStateException("the topics could not be listed", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted listing the topics", e);
        }
    }

    @Override
    public FetchFaultContract.Read readAll(ClusterSession session, int records) {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap(session));
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        // No automatic reset: an out-of-range position must reach the application, not be moved silently.
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        org.apache.kafka.common.TopicPartition partition = new org.apache.kafka.common.TopicPartition("contract-topic", 0);
        int read = 0;
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(config)) {
            consumer.assign(List.of(partition));
            consumer.seek(partition, 0);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (read < records && System.nanoTime() < deadline) {
                try {
                    read += consumer.poll(java.time.Duration.ofMillis(300)).count();
                } catch (org.apache.kafka.clients.consumer.OffsetOutOfRangeException e) {
                    // A client-side exception with no Errors mapping: the position is out of range (code 1).
                    return FetchFaultContract.Read.error(read, Errors.OFFSET_OUT_OF_RANGE.code());
                } catch (IllegalStateException e) {
                    // The consumer does not know every error code a Fetch can carry: one it does not handle is reported as an unexpected
                    // code, which is what a client told that code shows (LEADER_NOT_AVAILABLE and INVALID_RECORD are such codes).
                    java.util.regex.Matcher unexpected = java.util.regex.Pattern.compile("Unexpected error code (-?[0-9]+)").matcher(String.valueOf(e.getMessage()));
                    if (!unexpected.find()) {
                        throw e;
                    }
                    return FetchFaultContract.Read.error(read, Integer.parseInt(unexpected.group(1)));
                } catch (org.apache.kafka.common.KafkaException e) {
                    for (Throwable cause = e; cause != null; cause = cause.getCause()) {
                        Errors errors = Errors.forException(cause);
                        if (errors != Errors.UNKNOWN_SERVER_ERROR) {
                            return FetchFaultContract.Read.error(read, errors.code());
                        }
                    }
                    throw new IllegalStateException("the consumer failed in the client", e);
                }
            }
        }
        return FetchFaultContract.Read.complete(read);
    }

    /**
     * A client that does not know what to make of an error code reports "Unexpected error in XResponse: " and the text Kafka gives that
     * code: the code a client was told is then the one whose text it is (never UNKNOWN_SERVER_ERROR, whose text is generic).
     */
    private static java.util.OptionalInt errorNamedInMessage(Throwable throwable) {
        String message = String.valueOf(throwable.getMessage());
        if (!message.startsWith("Unexpected error in ")) {
            return java.util.OptionalInt.empty();
        }
        for (Errors errors : Errors.values()) {
            if (errors != Errors.UNKNOWN_SERVER_ERROR && errors != Errors.NONE && errors.message() != null && message.contains(errors.message())) {
                return java.util.OptionalInt.of(errors.code());
            }
        }
        return java.util.OptionalInt.empty();
    }

    @Override
    public TransactionFaultContract.Transacted transact(ClusterSession session, boolean withOffsets) {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap(session));
        config.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "contract-txn-" + java.util.UUID.randomUUID());
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "30000");
        config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "10000");
        config.put(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, "30000");
        KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(config);
        try {
            producer.initTransactions();
            producer.beginTransaction();
            producer.send(new ProducerRecord<>("contract-topic", 0, new byte[] {1}, new byte[] {1}));
            if (withOffsets) {
                producer.sendOffsetsToTransaction(
                        Map.of(new org.apache.kafka.common.TopicPartition("contract-topic", 0),
                                new org.apache.kafka.clients.consumer.OffsetAndMetadata(1)),
                        new org.apache.kafka.clients.consumer.ConsumerGroupMetadata("contract-txn-group"));
            }
            producer.commitTransaction();
            return TransactionFaultContract.Transacted.done();
        } catch (org.apache.kafka.common.KafkaException e) {
            for (Throwable cause = e; cause != null; cause = cause.getCause()) {
                Errors errors = Errors.forException(cause);
                if (errors != Errors.UNKNOWN_SERVER_ERROR) {
                    return TransactionFaultContract.Transacted.error(errors.code());
                }
            }
            for (Throwable cause = e; cause != null; cause = cause.getCause()) {
                java.util.OptionalInt named = errorNamedInMessage(cause);
                if (named.isPresent()) {
                    return TransactionFaultContract.Transacted.error(named.getAsInt());
                }
            }
            throw new IllegalStateException("the transactional producer failed in the client", e);
        } finally {
            producer.close(java.time.Duration.ofSeconds(5));
        }
    }

    @Override
    public InitProducerIdFaultContract.Initialized initialize(ClusterSession session) {
        return initializeProducer(session, null);
    }

    @Override
    public InitProducerIdFaultContract.Initialized initializeWithRecordAppendedAfter(ClusterSession session, Runnable beforeAppend) {
        return initializeProducer(session, beforeAppend);
    }

    /** Runs the hook on the application thread, in {@code send} before the record is appended (a producer interceptor of that thread). */
    private static final ThreadLocal<Runnable> BEFORE_APPEND = new ThreadLocal<>();

    public static final class BeforeAppend implements org.apache.kafka.clients.producer.ProducerInterceptor<byte[], byte[]> {
        @Override
        public ProducerRecord<byte[], byte[]> onSend(ProducerRecord<byte[], byte[]> record) {
            Runnable hook = BEFORE_APPEND.get();
            if (hook != null) {
                hook.run();
            }
            return record;
        }

        @Override
        public void onAcknowledgement(org.apache.kafka.clients.producer.RecordMetadata metadata, Exception exception) {}

        @Override
        public void close() {}

        @Override
        public void configure(Map<String, ?> configs) {}
    }

    /**
     * A new idempotent producer sends one record. {@code beforeAppend} runs on this thread before the record is appended (so the
     * client is made to handle the answer to its InitProducerId first).
     */
    private InitProducerIdFaultContract.Initialized initializeProducer(ClusterSession session, Runnable beforeAppend) {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap(session));
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "30000");
        config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "30000");
        config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "10000");
        if (beforeAppend != null) {
            config.put(ProducerConfig.INTERCEPTOR_CLASSES_CONFIG, BeforeAppend.class.getName());
            BEFORE_APPEND.set(beforeAppend);
        }
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(config)) {
            java.util.concurrent.Future<org.apache.kafka.clients.producer.RecordMetadata> sent =
                    producer.send(new ProducerRecord<>("contract-topic", 0, new byte[] {1}, new byte[] {1}));
            sent.get(40, TimeUnit.SECONDS);
            return InitProducerIdFaultContract.Initialized.succeeded();
        } catch (ExecutionException | org.apache.kafka.common.KafkaException e) {
            // After a fatal failure the client wraps the Kafka error it was told in a generic exception: look through
            // the causes for the first one that is a Kafka error, and never classify a failure of the traffic itself.
            for (Throwable cause = e; cause != null; cause = cause.getCause()) {
                Errors errors = Errors.forException(cause);
                if (errors != Errors.UNKNOWN_SERVER_ERROR) {
                    return InitProducerIdFaultContract.Initialized.error(errors.code());
                }
            }
            throw new IllegalStateException("the producer failed in the client", e);
        } catch (InterruptedException | java.util.concurrent.TimeoutException e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw new IllegalStateException("the producer did not finish", e);
        } finally {
            BEFORE_APPEND.remove();
        }
    }
    @Override
    public HeartbeatFaultContract.RebalancingMember join(ClusterSession session, String group) {
        return new PollingMember(session, group);
    }

    @Override
    public void prepare(ClusterSession session) {
        ResponsesRecorded.Watch watch = watchRecorded(session);
        lister(session);
        list(session);
        awaitRecorded(watch);
    }

    /**
     * Returns once every request the session has recorded has its response in the observed trace (ADR-0006,
     * completion-boundary synchronisation, {@link ResponsesRecorded}). The transport records a response after it has
     * written it, so the response to the last request of a preparation can be recorded after the client has read it,
     * and so after the contract arms its rule and fixes the replay cursor. A preparation that does not settle within
     * the bound fails the fixture; it is never taken as settled. The preparation is watched live from before its
     * first request, because the session keeps a bounded trace and its start may be gone by the end.
     */
    private ResponsesRecorded.Watch watchRecorded(ClusterSession session) {
        return ResponsesRecorded.watch(session, () -> lastRecorded.applyAsLong(session.id().value()));
    }

    private void awaitRecorded(ResponsesRecorded.Watch watch) {
        watch.await(java.time.Duration.ofSeconds(10));
    }

    private KafkaConsumer<byte[], byte[]> lister(ClusterSession session) {
        return listers.computeIfAbsent(session.id().value(), key -> {
            Properties config = new Properties();
            config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap(session));
            config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
            config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
            return new KafkaConsumer<>(config);
        });
    }

    @Override
    public ListOffsetsFaultContract.Listed list(ClusterSession session) {
        KafkaConsumer<byte[], byte[]> consumer = lister(session);
        try {
            consumer.endOffsets(List.of(new org.apache.kafka.common.TopicPartition("contract-topic", 0)),
                    java.time.Duration.ofSeconds(30));
            return ListOffsetsFaultContract.Listed.succeeded();
        } catch (org.apache.kafka.common.errors.TimeoutException e) {
            throw new IllegalStateException("the end offsets request did not finish", e);
        } catch (RuntimeException e) {
            Errors errors = Errors.forException(e);
            if (errors == Errors.UNKNOWN_SERVER_ERROR) {
                throw new IllegalStateException("the end offsets request failed in the client", e);
            }
            return ListOffsetsFaultContract.Listed.error(errors.code());
        }
    }

    @Override
    public TopicIncarnationContract.ReadFrom readFrom(ClusterSession session, long offset) {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap(session));
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        // No automatic reset: a position that is out of range must reach the application, not be moved silently.
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        org.apache.kafka.common.TopicPartition partition = new org.apache.kafka.common.TopicPartition("contract-topic", 0);
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(config)) {
            consumer.assign(List.of(partition));
            consumer.seek(partition, offset);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (System.nanoTime() < deadline) {
                try {
                    var records = consumer.poll(java.time.Duration.ofMillis(500));
                    for (var record : records) {
                        return TopicIncarnationContract.ReadFrom.returned(record.offset());
                    }
                } catch (org.apache.kafka.clients.consumer.OffsetOutOfRangeException e) {
                    return TopicIncarnationContract.ReadFrom.rangeError();
                }
            }
            throw new IllegalStateException("the read from offset " + offset + " neither returned a record nor was out of range");
        }
    }

    @Override
    public void prepare(ClusterSession session, String group) {
        ResponsesRecorded.Watch watch = watchRecorded(session);
        fetcher(session, group);
        awaitRecorded(watch);
    }

    private KafkaConsumer<byte[], byte[]> fetcher(ClusterSession session, String group) {
        return fetchers.computeIfAbsent(session.id().value() + "/" + group, key -> {
            Properties config = new Properties();
            config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap(session));
            config.put(ConsumerConfig.GROUP_ID_CONFIG, group);
            config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
            config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
            config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
            KafkaConsumer<byte[], byte[]> created = new KafkaConsumer<>(config);
            org.apache.kafka.common.TopicPartition partition = new org.apache.kafka.common.TopicPartition("contract-topic", 0);
            created.assign(List.of(partition));
            // kfake answers an OffsetFetch for a group it has no record of with GROUP_ID_NOT_FOUND, which an Apache
            // Kafka client treats as an unexpected error (a difference to check against real Kafka, #26), so the
            // group is made to exist first. This commit is an OffsetCommit, not counted by a rule on OffsetFetch.
            created.commitSync(Map.of(partition, new org.apache.kafka.clients.consumer.OffsetAndMetadata(0)));
            return created;
        });
    }

    @Override
    public OffsetFetchFaultContract.Fetched fetch(ClusterSession session, String group) {
        KafkaConsumer<byte[], byte[]> consumer = fetcher(session, group);
        try {
            consumer.committed(java.util.Set.of(new org.apache.kafka.common.TopicPartition("contract-topic", 0)),
                    java.time.Duration.ofSeconds(30));
            return OffsetFetchFaultContract.Fetched.succeeded();
        } catch (org.apache.kafka.common.errors.TimeoutException e) {
            throw new IllegalStateException("the offset fetch of " + group + " did not finish", e);
        } catch (RuntimeException e) {
            Errors errors = Errors.forException(e);
            if (errors == Errors.UNKNOWN_SERVER_ERROR) {
                // Not a Kafka error the client was told: a failure of the traffic itself, never classified as one.
                throw new IllegalStateException("the offset fetch of " + group + " failed in the client", e);
            }
            return OffsetFetchFaultContract.Fetched.error(errors.code());
        }
    }

    @Override
    public GroupStateContract.Member join(ClusterSession session, String group, Optional<String> instanceId) {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap(session));
        config.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        instanceId.ifPresent(id -> config.put(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, id));
        KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(config);
        members.add(consumer);
        consumer.subscribe(List.of("contract-topic"));
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (consumer.assignment().isEmpty()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("the consumer of " + group + " was not assigned its partition within 60 seconds");
            }
            consumer.poll(java.time.Duration.ofMillis(200));
        }
        return () -> {
            members.remove(consumer);
            consumer.close(java.time.Duration.ofSeconds(10));
        };
    }

    @Override
    public int coordinatorOf(ClusterSession session, String group) {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap(session));
        try (Admin admin = Admin.create(config)) {
            return admin.describeConsumerGroups(List.of(group)).describedGroups().get(group)
                    .get(15, TimeUnit.SECONDS).coordinator().id();
        } catch (Exception e) {
            throw new IllegalStateException("could not read the coordinator of group " + group, e);
        }
    }

    @Override
    public int coordinatorOfShare(ClusterSession session, String wireKey) {
        return NativePatchProbe.findShareCoordinatorNode(session.bootstrapEndpoints().addresses().get(0), wireKey);
    }

    @Override
    public int coordinatorOfTransaction(ClusterSession session, String transactionalId) {
        return NativePatchProbe.findTransactionCoordinatorNode(session.bootstrapEndpoints().addresses().get(0), transactionalId);
    }

    @Override
    public List<EndpointsContract.BrokerAddress> brokers(ClusterSession session) {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap(session));
        try (Admin admin = Admin.create(config)) {
            return admin.describeCluster().nodes().get(15, TimeUnit.SECONDS).stream()
                    .map(node -> new EndpointsContract.BrokerAddress(node.id(), node.host(), node.port()))
                    .toList();
        } catch (Exception e) {
            throw new IllegalStateException("could not read the brokers of " + session.id(), e);
        }
    }

    @Override
    public BrokerLifecycleContract.Membership membership(ClusterSession session) {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap(session));
        try (Admin admin = Admin.create(config)) {
            var cluster = admin.describeCluster();
            Map<Integer, String> addresses = new java.util.TreeMap<>();
            cluster.nodes().get(15, TimeUnit.SECONDS).forEach(node -> addresses.put(node.id(), node.host() + ":" + node.port()));
            int controller = cluster.controller().get(15, TimeUnit.SECONDS).id();
            return new BrokerLifecycleContract.Membership(java.util.Set.copyOf(addresses.keySet()), controller, addresses);
        } catch (Exception e) {
            throw new IllegalStateException("could not read the brokers of " + session.id(), e);
        }
    }

    @Override
    public void answers(String hostAndPort) {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, hostAndPort);
        Admin admin = Admin.create(config);
        boolean answered = false;
        try {
            admin.describeCluster().nodes().get(15, TimeUnit.SECONDS);
            answered = true;
        } catch (Exception e) {
            throw new AssertionError("the broker at " + hostAndPort + " does not answer a Kafka client", e);
        } finally {
            // The 15 s bound has decided it; a call still in flight is abandoned, not waited for until the client's own 60 s default API timeout.
            admin.close(answered ? java.time.Duration.ofSeconds(10) : java.time.Duration.ZERO);
        }
    }

    @Override
    public java.util.Optional<TopicsContract.TopicDescription> describe(ClusterSession session, String topic) {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap(session));
        try (Admin admin = Admin.create(config)) {
            TopicDescription description;
            try {
                description = admin.describeTopics(List.of(topic)).allTopicNames().get(15, TimeUnit.SECONDS).get(topic);
            } catch (ExecutionException e) {
                if (e.getCause() instanceof org.apache.kafka.common.errors.UnknownTopicOrPartitionException) {
                    return java.util.Optional.empty();
                }
                throw e;
            }
            org.apache.kafka.common.config.ConfigResource resource =
                    new org.apache.kafka.common.config.ConfigResource(org.apache.kafka.common.config.ConfigResource.Type.TOPIC, topic);
            Map<String, String> configs = new java.util.HashMap<>();
            admin.describeConfigs(List.of(resource)).all().get(15, TimeUnit.SECONDS).get(resource).entries()
                    .forEach(entry -> {
                        if (entry.value() != null) {
                            configs.put(entry.name(), entry.value());
                        }
                    });
            return java.util.Optional.of(new TopicsContract.TopicDescription(
                    description.topicId().toString(), description.partitions().size(), configs));
        } catch (Exception e) {
            throw new IllegalStateException("could not describe " + topic, e);
        }
    }

    @Override
    public java.util.Optional<TopicsContract.TopicDescription> askForCreatingIt(ClusterSession session, String topic) {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap(session));
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "4000");
        config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "4000");
        config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "6000");
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(config)) {
            // the producer asks Metadata for the topic and allows the cluster to create it
            producer.partitionsFor(topic);
        } catch (org.apache.kafka.common.errors.TimeoutException e) {
            return java.util.Optional.empty();
        }
        return describe(session, topic);
    }

    private final java.util.List<HeldClient> heldClients = new java.util.concurrent.CopyOnWriteArrayList<>();

    /**
     * One request of an unmodified Kafka client on connections of its own: a producer sends one record, or a consumer
     * assigned the partition and not a member of any group commits one offset. It is started and not awaited: a held
     * request does not answer, so the client waits in the background (with timeouts far above the contract's own).
     */
    @Override
    public PendingRequest start(ClusterSession session, Api api) {
        HeldClient client;
        switch (api) {
            case PRODUCE:
                client = new HeldProduce(session);
                break;
            case END_TXN:
                client = new HeldEndTxn(session);
                break;
            default:
                client = new HeldCommit(session);
        }
        heldClients.add(client);
        client.begin();
        return client;
    }

    /** A request of a client the test started, and the client behind it. */
    private abstract static class HeldClient implements PendingRequest {
        private volatile boolean connectionLost;

        /** Starts the request. */
        abstract void begin();

        /** What the request came to once it is done: null if it succeeded, the failure otherwise. */
        abstract Throwable result();

        /** Whether the request has finished, one way or another. */
        abstract boolean done();

        /** Closes the client, which closes its connections, and returns once it has. */
        abstract void terminate();

        @Override
        public Optional<Outcome> outcome() {
            if (!done()) {
                return Optional.empty();
            }
            Throwable failure = result();
            if (failure == null) {
                return Optional.of(Outcome.ACKNOWLEDGED);
            }
            return Optional.of(
                    connectionLost || failure instanceof NetworkException ? Outcome.CONNECTION_LOST : Outcome.FAILED);
        }

        @Override
        public Outcome awaitOutcome(java.time.Duration timeout) {
            long deadline = System.nanoTime() + timeout.toNanos();
            while (System.nanoTime() < deadline) {
                Optional<Outcome> outcome = outcome();
                if (outcome.isPresent()) {
                    return outcome.get();
                }
                try {
                    Thread.sleep(5);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
            return outcome().orElseThrow(() -> new AssertionError("the client learned nothing within " + timeout));
        }

        @Override
        public void loseConnection() {
            connectionLost = true;
            terminate();
        }
    }

    private static final class HeldProduce extends HeldClient {
        private final KafkaProducer<byte[], byte[]> producer;
        private volatile java.util.concurrent.Future<?> sent;

        HeldProduce(ClusterSession session) {
            Properties config = new Properties();
            config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap(session));
            config.put(ProducerConfig.RETRIES_CONFIG, 0);
            config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, false);
            config.put(ProducerConfig.ACKS_CONFIG, "1");
            config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 120_000);
            config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 130_000);
            config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 20_000);
            config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
            config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
            this.producer = new KafkaProducer<>(config);
        }

        @Override
        void begin() {
            sent = producer.send(new ProducerRecord<>("contract-topic", 0, null, "value".getBytes()));
        }

        @Override
        boolean done() {
            return sent != null && sent.isDone();
        }

        @Override
        Throwable result() {
            try {
                sent.get(1, TimeUnit.SECONDS);
                return null;
            } catch (ExecutionException e) {
                return e.getCause();
            } catch (java.util.concurrent.TimeoutException e) {
                throw new IllegalStateException("a finished send did not yield its result", e);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }

        @Override
        void terminate() {
            // Zero patience: pending sends fail and the connections are closed, which is the client going away.
            producer.close(java.time.Duration.ZERO);
        }
    }

    // --- transaction visibility (D5b-03, D3-13, D5b-10) ---

    @Override
    public studio.goodlabs.kafka.kestrel.contract.TransactionVisibilityContract.OpenTransaction begin(ClusterSession session, int records) {
        return begin(session, "kestrel-visibility-" + System.nanoTime(), java.time.Duration.ofSeconds(60), records);
    }

    @Override
    public studio.goodlabs.kafka.kestrel.contract.TransactionVisibilityContract.OpenTransaction begin(
            ClusterSession session, String transactionalId, java.time.Duration timeout, int records) {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap(session));
        config.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, transactionalId);
        config.put(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, (int) timeout.toMillis());
        config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 30_000);
        config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 60_000);
        config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 30_000);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(config);
        try {
            producer.initTransactions();
            producer.beginTransaction();
            for (int i = 0; i < records; i++) {
                producer.send(new ProducerRecord<>("contract-topic", 0, null, "value".getBytes())).get(30, TimeUnit.SECONDS);
            }
        } catch (Exception e) {
            producer.close(java.time.Duration.ZERO);
            throw new AssertionError("the transaction could not be opened", e);
        }
        return new studio.goodlabs.kafka.kestrel.contract.TransactionVisibilityContract.OpenTransaction() {
            @Override
            public void commit() {
                producer.commitTransaction();
            }

            @Override
            public studio.goodlabs.kafka.kestrel.contract.TransactionVisibilityContract.CommitResult tryCommit() {
                try {
                    producer.commitTransaction();
                    return studio.goodlabs.kafka.kestrel.contract.TransactionVisibilityContract.CommitResult.ACKNOWLEDGED;
                } catch (RuntimeException e) {
                    Errors errors = Errors.forException(e);
                    return studio.goodlabs.kafka.kestrel.contract.TransactionVisibilityContract.CommitResult.failed(
                            errors == Errors.UNKNOWN_SERVER_ERROR ? java.util.OptionalInt.empty() : java.util.OptionalInt.of(errors.code()));
                }
            }

            @Override
            public void abort() {
                producer.abortTransaction();
            }

            @Override
            public void close() {
                producer.close(java.time.Duration.ofSeconds(2));
            }
        };
    }

    @Override
    public void produce(ClusterSession session, int records) {
        produceKeyed(session, java.util.stream.IntStream.range(0, records).mapToObj(i -> "k" + i).toList());
    }

    @Override
    public studio.goodlabs.kafka.kestrel.contract.TransactionVisibilityContract.IsolationView view(ClusterSession session, boolean readCommitted) {
        return new studio.goodlabs.kafka.kestrel.contract.TransactionVisibilityContract.IsolationView() {
            private KafkaConsumer<byte[], byte[]> consumer() {
                Properties config = new Properties();
                config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap(session));
                config.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, readCommitted ? "read_committed" : "read_uncommitted");
                config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
                config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
                config.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 30_000);
                config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
                config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
                KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(config);
                consumer.assign(List.of(new org.apache.kafka.common.TopicPartition("contract-topic", 0)));
                return consumer;
            }

            @Override
            public long endOffset() {
                org.apache.kafka.common.TopicPartition partition = new org.apache.kafka.common.TopicPartition("contract-topic", 0);
                try (KafkaConsumer<byte[], byte[]> consumer = consumer()) {
                    return consumer.endOffsets(List.of(partition)).get(partition);
                }
            }

            @Override
            public int visibleRecords() {
                try (KafkaConsumer<byte[], byte[]> consumer = consumer()) {
                    int seen = 0;
                    int empty = 0;
                    while (empty < 2) {
                        int n = consumer.poll(java.time.Duration.ofMillis(1000)).count();
                        seen += n;
                        empty = n == 0 ? empty + 1 : 0;
                    }
                    return seen;
                }
            }
        };
    }

    /**
     * An unmodified transactional producer that begins a transaction, has one record acknowledged and then commits:
     * the commit is the EndTxn a hold holds (D3-12). Everything before it runs in {@link #begin()}.
     */
    private static final class HeldEndTxn extends HeldClient {
        private static final java.util.concurrent.atomic.AtomicInteger IDS = new java.util.concurrent.atomic.AtomicInteger();
        private final KafkaProducer<byte[], byte[]> producer;
        private final java.util.concurrent.CompletableFuture<Void> result = new java.util.concurrent.CompletableFuture<>();
        private Thread thread;

        HeldEndTxn(ClusterSession session) {
            Properties config = new Properties();
            config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap(session));
            config.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "kestrel-hold-" + IDS.incrementAndGet() + "-" + System.nanoTime());
            config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 120_000);
            config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 130_000);
            config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 120_000);
            config.put(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, 120_000);
            config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
            config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
            this.producer = new KafkaProducer<>(config);
        }

        @Override
        void begin() {
            try {
                producer.initTransactions();
                producer.beginTransaction();
                producer.send(new ProducerRecord<>("contract-topic", 0, null, "value".getBytes())).get(30, TimeUnit.SECONDS);
            } catch (Exception e) {
                producer.close(java.time.Duration.ZERO);
                throw new AssertionError("the transaction could not be begun before its commit", e);
            }
            thread = new Thread(() -> {
                try {
                    producer.commitTransaction();
                    result.complete(null);
                } catch (Throwable t) {
                    result.completeExceptionally(t);
                } finally {
                    producer.close(java.time.Duration.ZERO);
                }
            }, "held-end-txn");
            thread.setDaemon(true);
            thread.start();
        }

        @Override
        boolean done() {
            return result.isDone();
        }

        @Override
        Throwable result() {
            try {
                result.join();
                return null;
            } catch (java.util.concurrent.CompletionException e) {
                return e.getCause();
            }
        }

        @Override
        void terminate() {
            // Zero patience: the commit fails and the connections are closed, which is the client going away.
            producer.close(java.time.Duration.ZERO);
            try {
                thread.join(15_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            if (thread.isAlive()) {
                throw new AssertionError("the committing producer did not give up its connections");
            }
        }
    }

    private static final class HeldCommit extends HeldClient {
        private final KafkaConsumer<byte[], byte[]> consumer;
        private final org.apache.kafka.common.TopicPartition partition =
                new org.apache.kafka.common.TopicPartition("contract-topic", 0);
        private final java.util.concurrent.CompletableFuture<Void> result = new java.util.concurrent.CompletableFuture<>();
        private Thread thread;

        HeldCommit(ClusterSession session) {
            Properties config = new Properties();
            config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap(session));
            config.put(ConsumerConfig.GROUP_ID_CONFIG, studio.goodlabs.kafka.kestrel.contract.OffsetCommitFaultContract.GROUP);
            config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
            config.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, 120_000);
            config.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 120_000);
            config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
            config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
            this.consumer = new KafkaConsumer<>(config);
            this.consumer.assign(List.of(partition));
        }

        @Override
        void begin() {
            // A consumer is not thread-safe: it lives on this thread, which also closes it.
            thread = new Thread(() -> {
                try {
                    consumer.commitSync(
                            Map.of(partition, new org.apache.kafka.clients.consumer.OffsetAndMetadata(COMMIT_OFFSET)),
                            java.time.Duration.ofSeconds(120));
                    result.complete(null);
                } catch (Throwable t) {
                    result.completeExceptionally(t);
                } finally {
                    consumer.close(java.time.Duration.ZERO);
                }
            }, "held-commit");
            thread.setDaemon(true);
            thread.start();
        }

        @Override
        boolean done() {
            return result.isDone();
        }

        @Override
        Throwable result() {
            try {
                result.join();
                return null;
            } catch (java.util.concurrent.CompletionException e) {
                return e.getCause();
            }
        }

        @Override
        void terminate() {
            consumer.wakeup();
            try {
                thread.join(15_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            if (thread.isAlive()) {
                throw new AssertionError("the committing client did not close its connections");
            }
        }
    }

    @Override
    public void close() {
        heldClients.forEach(client -> {
            try {
                client.terminate();
            } catch (RuntimeException | AssertionError ignored) {
                // a client the test already closed
            }
        });
        heldClients.clear();
        producers.values().forEach(p -> p.close(java.time.Duration.ofSeconds(2)));
        producers.clear();
        committers.values().forEach(c -> c.close(java.time.Duration.ofSeconds(2)));
        committers.clear();
        discoverers.values().forEach(a -> a.close(java.time.Duration.ofSeconds(2)));
        discoverers.clear();
        members.forEach(m -> m.close(java.time.Duration.ofSeconds(2)));
        members.clear();
        fetchers.values().forEach(c -> c.close(java.time.Duration.ofSeconds(2)));
        fetchers.clear();
        listers.values().forEach(c -> c.close(java.time.Duration.ofSeconds(2)));
        listers.clear();
    }
}
