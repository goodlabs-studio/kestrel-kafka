// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.message.FindCoordinatorRequestData;
import org.apache.kafka.common.message.OffsetCommitRequestData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.requests.AbstractRequest;
import org.apache.kafka.common.requests.AbstractResponse;
import org.apache.kafka.common.requests.FindCoordinatorRequest;
import org.apache.kafka.common.requests.FindCoordinatorResponse;
import org.apache.kafka.common.requests.MetadataRequest;
import org.apache.kafka.common.requests.MetadataResponse;
import org.apache.kafka.common.requests.OffsetCommitRequest;
import org.apache.kafka.common.requests.OffsetCommitResponse;
import org.apache.kafka.common.requests.OffsetFetchRequest;
import org.apache.kafka.common.requests.OffsetFetchResponse;
import org.apache.kafka.common.requests.RequestHeader;
import org.apache.kafka.common.requests.ResponseHeader;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import studio.goodlabs.kafka.kestrel.api.OperationBinding;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.CoordinatorDiscoveryReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.PartitionedOffsetReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolExchangeReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.kafka.PartitionOffsetResult;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.OperationRequest;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;

/**
 * A team's group tooling as a Java {@link OperationBinding}: a publisher on the Kafka client, and a small offset tool that talks to the group coordinator
 * itself (it discovers the coordinator of its group, commits and fetches offsets without joining the group, and looks coordinators up) over plain Kafka
 * protocol frames written with the client library's own message classes. It is handed the operations and the configuration of its actors (the group each
 * commits for) and never what the experiment expects; it reports what the cluster answered, exactly as received.
 *
 * <p>It is the Java counterpart of the Go reference binding's group client; the two are held to the same judgments (see {@code RemoteBindingEquivalenceTest}).
 * The defects are its negative controls: a tool that does not report what it did, that commits another offset than the one it was asked to, that says every
 * commit succeeded, or that names the wrong coordinator, never passes.
 */
final class GroupClientBinding implements OperationBinding {
    /** What a faulty tool does. {@code NONE} is the honest tool. */
    enum Defect { NONE, FORGETS_TO_REPORT_EXCHANGES, COMMITS_ANOTHER_OFFSET, REPORTS_EVERY_COMMIT_AS_ACCEPTED, NAMES_THE_WRONG_COORDINATOR }

    private final Defect defect;

    GroupClientBinding(Defect defect) { this.defect = defect; }

    @Override public ClientProfile clientProfile() { return ClientProfile.declared("group-client/1", Set.of()); }

    @Override public Capabilities capabilities() {
        return Capabilities.performing(ActorWorkload.Open.class, ActorWorkload.Close.class, ActorWorkload.Metadata.class, ActorWorkload.Produce.class, ActorWorkload.Readback.class,
                ActorWorkload.WireMetadata.class, ActorWorkload.GroupExchange.class, ActorWorkload.LookupCoordinator.class, ActorWorkload.PartitionedOffsetCommit.class,
                ActorWorkload.PartitionedOffsetFetch.class);
    }

    /** It can discover a group's coordinator, commit and fetch without joining; the other group operations (join, sync, heartbeat, leave) are not its business. */
    @Override public java.util.Optional<String> unsupported(OperationRequest request, ExecutionTarget target) {
        for (var planned : request.plan().actions())
            if (planned.action() instanceof ActorWorkload.GroupExchange exchange && !Set.of(ActorWorkload.GroupOperation.DISCOVER, ActorWorkload.GroupOperation.COMMIT,
                    ActorWorkload.GroupOperation.FETCH).contains(exchange.operation()))
                return java.util.Optional.of("the group client does not perform the group operation " + exchange.operation() + " (action " + planned.id().value() + ")");
        return OperationBinding.super.unsupported(request, target);
    }

    @Override public Session open(ActorWorkload plan, BootstrapEndpoints endpoints, BindingContext context) {
        return new Run(plan, endpoints.asBootstrapServers());
    }

    private final class Run implements Session {
        private final ActorWorkload plan;
        private final String bootstrap;
        private final Map<String, KafkaProducer<byte[], byte[]>> producers = new HashMap<>();
        private final Map<String, Wire> wires = new HashMap<>();
        private final List<ClientOperationReport.Receipt> sends = new ArrayList<>();
        private final List<ActorReadReport.Read> reads = new ArrayList<>();
        private final List<ProtocolExchangeReport.Receipt> exchanges = new ArrayList<>();
        private final List<ActorWireReport.Response> responses = new ArrayList<>();
        private final List<CoordinatorDiscoveryReport.Lookup> lookups = new ArrayList<>();
        private final List<PartitionedOffsetReport.Receipt> offsets = new ArrayList<>();

        Run(ActorWorkload plan, String bootstrap) { this.plan = plan; this.bootstrap = bootstrap; }

        private String groupOf(String actor) {
            return plan.actors().stream().filter(a -> a.id().equals(actor)).map(ActorWorkload.Actor::group).findFirst().orElse("");
        }

        private Wire wire(String actor) {
            var wire = wires.get(actor);
            if (wire == null) throw new IllegalStateException("actor " + actor + " has no open connection");
            return wire;
        }

        @Override public void execute(ActionId id, ActorWorkload.Action inputs) throws Exception {
            if (inputs instanceof ActorWorkload.Open open) open(open.actor());
            else if (inputs instanceof ActorWorkload.Close close) close(close.actor());
            else if (inputs instanceof ActorWorkload.Metadata refresh) producers.get(refresh.actor()).partitionsFor(plan.topic());
            else if (inputs instanceof ActorWorkload.Produce produce) produce(id, produce);
            else if (inputs instanceof ActorWorkload.Readback readback)
                reads.add(new ActorReadReport.Read(id, ActorReadReport.Kind.READBACK, readback.isolation(), 0, readTopic(readback.isolation())));
            else if (inputs instanceof ActorWorkload.WireMetadata ask) exchanges.add(metadata(id, ask));
            else if (inputs instanceof ActorWorkload.GroupExchange exchange) groupExchange(id, exchange);
            else if (inputs instanceof ActorWorkload.LookupCoordinator lookup) lookup(id, lookup);
            else if (inputs instanceof ActorWorkload.PartitionedOffsetCommit commit) commitPartitions(id, commit);
            else if (inputs instanceof ActorWorkload.PartitionedOffsetFetch fetch) fetchPartitions(id, fetch);
            else throw new UnsupportedOperationException(inputs.getClass().getSimpleName());
        }

        private void open(String actor) throws IOException {
            var declared = plan.actors().stream().filter(a -> a.id().equals(actor)).findFirst().orElseThrow();
            switch (declared.role()) {
                case PRODUCER, IDEMPOTENT_PRODUCER -> {
                    var config = new Properties();
                    config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
                    config.put(CommonClientConfigs.CLIENT_ID_CONFIG, "group-client." + actor);
                    config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, declared.role() == ActorWorkload.Role.IDEMPOTENT_PRODUCER);
                    config.put(ProducerConfig.ACKS_CONFIG, "all");
                    producers.put(actor, new KafkaProducer<>(config, new ByteArraySerializer(), new ByteArraySerializer()));
                }
                case WIRE, CLASSIC_GROUP_WIRE -> wires.put(actor, Wire.open(bootstrap, 20_000));
                default -> throw new UnsupportedOperationException("the group client has no actor of role " + declared.role());
            }
        }

        private void close(String actor) {
            var producer = producers.remove(actor);
            if (producer != null) producer.close(Duration.ofSeconds(5));
            var wire = wires.remove(actor);
            if (wire != null) wire.close();
        }

        private void produce(ActionId id, ActorWorkload.Produce produce) throws Exception {
            var topic = plan.topicOf(produce.topic());
            var acks = new ArrayList<ClientOperationReport.Ack>();
            for (var record : produce.records()) {
                int partition = ((ActorWorkload.Fixed) record.partition()).partition();
                try {
                    var metadata = producers.get(produce.actor()).send(new ProducerRecord<>(topic, partition, record.key() == null ? null : record.key().getBytes(StandardCharsets.UTF_8),
                            record.value().getBytes(StandardCharsets.UTF_8))).get(60, TimeUnit.SECONDS);
                    acks.add(new ClientOperationReport.Ack(topic, partition, metadata.offset(), record.key(), record.value(), ""));
                } catch (java.util.concurrent.ExecutionException failed) {
                    acks.add(new ClientOperationReport.Ack(topic, partition, -1, record.key(), record.value(), String.valueOf(failed.getCause())));
                }
            }
            sends.add(new ClientOperationReport.Produced(id, produce.actor(), acks));
        }

        /** The exact Metadata request it was handed, at the version it was handed, and what the cluster answered for the topic and the brokers. */
        private ProtocolExchangeReport.Metadata metadata(ActionId id, ActorWorkload.WireMetadata ask) throws IOException {
            var response = wire(ask.actor()).call(MetadataResponse.class, ApiKeys.METADATA, (short) ask.version(), new MetadataRequest.Builder(List.of(ask.topic()), ask.allowAutoCreation()), ask.timeoutMillis());
            var brokers = new ArrayList<Integer>();
            response.data().brokers().forEach(b -> brokers.add(b.nodeId()));
            brokers.sort(Integer::compare);
            var topic = response.data().topics().find(ask.topic());
            if (topic == null) throw new IllegalStateException("the Metadata response does not name " + ask.topic());
            var partitions = topic.partitions().stream().map(p -> new ProtocolExchangeReport.Partition(p.partitionIndex(), p.errorCode(), p.leaderId(),
                    List.copyOf(p.replicaNodes()), List.copyOf(p.offlineReplicas()))).toList();
            var hex = ask.version() >= 10 && topic.errorCode() == 0 ? "%016x%016x".formatted(topic.topicId().getMostSignificantBits(), topic.topicId().getLeastSignificantBits()) : "";
            return new ProtocolExchangeReport.Metadata(ask.actor(), id, ask.topic(), topic.errorCode(), partitions, brokers, hex, OptionalInt.empty());
        }

        private FindCoordinatorResponse findCoordinator(Wire wire, FindCoordinatorRequest.CoordinatorType type, String key, int timeoutMillis) throws IOException {
            var data = new FindCoordinatorRequestData().setKeyType(type.id()).setKey(key);
            return wire.call(FindCoordinatorResponse.class, ApiKeys.FIND_COORDINATOR, (short) 3, new FindCoordinatorRequest.Builder(data), timeoutMillis);
        }

        private void groupExchange(ActionId id, ActorWorkload.GroupExchange exchange) throws IOException {
            var group = groupOf(exchange.actor());
            var wire = wire(exchange.actor());
            int timeout = exchange.timeoutMillis();
            int error;
            var offset = OptionalLong.empty();
            switch (exchange.operation()) {
                case DISCOVER -> {
                    var found = findCoordinator(wire, FindCoordinatorRequest.CoordinatorType.GROUP, group, timeout);
                    error = found.data().errorCode();
                    // A discovered coordinator is where the tool talks to from then on: the member's connection moves to it.
                    if (error == 0) wires.put(exchange.actor(), wire.moveTo(found.data().host() + ":" + found.data().port(), timeout));
                }
                case COMMIT -> {
                    long asked = exchange.offset().orElseThrow() + (defect == Defect.COMMITS_ANOTHER_OFFSET ? 1 : 0);
                    var results = commit(wire, group, List.of(new ActorWorkload.CommitOffset(0, asked)), timeout);
                    error = results.get(0).error();
                }
                case FETCH -> {
                    var results = fetch(wire, group, List.of(0), timeout);
                    error = results.get(0).error();
                    if (!results.get(0).absent() && error == 0) offset = OptionalLong.of(results.get(0).offset());
                }
                default -> throw new UnsupportedOperationException(exchange.operation().name());
            }
            if (defect == Defect.REPORTS_EVERY_COMMIT_AS_ACCEPTED && exchange.operation() == ActorWorkload.GroupOperation.COMMIT) error = 0;
            if (defect != Defect.FORGETS_TO_REPORT_EXCHANGES) responses.add(new ActorWireReport.Response(id, ActorWireReport.Kind.GROUP, List.of(error), offset));
        }

        private void lookup(ActionId id, ActorWorkload.LookupCoordinator lookup) throws IOException {
            var type = lookup.kind() == studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKind.GROUP ? FindCoordinatorRequest.CoordinatorType.GROUP : FindCoordinatorRequest.CoordinatorType.TRANSACTION;
            var key = lookup.keys().get(0);
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(lookup.timeoutMillis());
            var preceding = new ArrayList<Integer>();
            while (true) {
                var found = findCoordinator(wire(lookup.actor()), type, key, lookup.timeoutMillis());
                int error = found.data().errorCode();
                // Only the coordinator's own retriable answers (load in progress, not available) are repeated, and each one is reported.
                if (lookup.retryRetriable() && (error == 14 || error == 15) && System.nanoTime() < deadline) {
                    preceding.add(error);
                    try { Thread.sleep(100); } catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); throw new IOException(interrupted); }
                    continue;
                }
                int node = found.data().nodeId() + (defect == Defect.NAMES_THE_WRONG_COORDINATOR ? 1 : 0);
                var named = error == 0 ? new CoordinatorDiscoveryReport.Key(key, 0, node, found.data().host() + ":" + found.data().port()) : new CoordinatorDiscoveryReport.Key(key, error, -1, "");
                if (defect != Defect.FORGETS_TO_REPORT_EXCHANGES)
                    lookups.add(new CoordinatorDiscoveryReport.Lookup(lookup.actor(), id, lookup.kind(), lookup.version(), preceding.size() + 1, preceding, List.of(named)));
                return;
            }
        }

        private void commitPartitions(ActionId id, ActorWorkload.PartitionedOffsetCommit commit) throws IOException {
            var asked = commit.offsets().stream().map(o -> new ActorWorkload.CommitOffset(o.partition(), o.offset() + (defect == Defect.COMMITS_ANOTHER_OFFSET ? 1 : 0))).toList();
            var results = commit(wire(commit.actor()), groupOf(commit.actor()), asked, commit.timeoutMillis());
            if (defect == Defect.REPORTS_EVERY_COMMIT_AS_ACCEPTED) results = results.stream().map(r -> new PartitionOffsetResult(r.partition(), r.offset(), 0, false)).toList();
            if (defect != Defect.FORGETS_TO_REPORT_EXCHANGES) offsets.add(new PartitionedOffsetReport.Receipt(commit.actor(), id, results));
        }

        private void fetchPartitions(ActionId id, ActorWorkload.PartitionedOffsetFetch fetch) throws IOException {
            offsets.add(new PartitionedOffsetReport.Receipt(fetch.actor(), id, fetch(wire(fetch.actor()), groupOf(fetch.actor()), fetch.partitions(), fetch.timeoutMillis())));
        }

        /** One memberless OffsetCommit: each partition's own answer, in the order asked. */
        private List<PartitionOffsetResult> commit(Wire wire, String group, List<ActorWorkload.CommitOffset> offsets, int timeoutMillis) throws IOException {
            var partitions = new ArrayList<OffsetCommitRequestData.OffsetCommitRequestPartition>();
            for (var o : offsets) partitions.add(new OffsetCommitRequestData.OffsetCommitRequestPartition().setPartitionIndex(o.partition()).setCommittedOffset(o.offset())
                    .setCommittedLeaderEpoch(-1).setCommittedMetadata(""));
            var data = new OffsetCommitRequestData().setGroupId(group).setGenerationIdOrMemberEpoch(-1).setMemberId("")
                    .setTopics(List.of(new OffsetCommitRequestData.OffsetCommitRequestTopic().setName(plan.topic()).setPartitions(partitions)));
            var response = wire.call(OffsetCommitResponse.class, ApiKeys.OFFSET_COMMIT, (short) 7, new OffsetCommitRequest.Builder(data), timeoutMillis);
            var answered = new HashMap<Integer, Integer>();
            for (var topic : response.data().topics()) if (plan.topic().equals(topic.name())) for (var p : topic.partitions()) answered.put(p.partitionIndex(), (int) p.errorCode());
            var results = new ArrayList<PartitionOffsetResult>();
            for (var o : offsets) {
                var error = answered.get(o.partition());
                if (error == null) throw new IllegalStateException("the OffsetCommit response does not name partition " + o.partition());
                results.add(new PartitionOffsetResult(o.partition(), o.offset(), error, false));
            }
            return results;
        }

        /** One OffsetFetch: each partition's error and committed offset (none when it has no commit), in the order asked. */
        private List<PartitionOffsetResult> fetch(Wire wire, String group, List<Integer> partitions, int timeoutMillis) throws IOException {
            var asked = partitions.stream().map(p -> new TopicPartition(plan.topic(), p)).toList();
            var response = wire.call(OffsetFetchResponse.class, ApiKeys.OFFSET_FETCH, (short) 7, new OffsetFetchRequest.Builder(group, false, asked, false), timeoutMillis);
            var results = new ArrayList<PartitionOffsetResult>();
            for (int i = 0; i < asked.size(); i++) {
                int partition = partitions.get(i);
                if (response.error().code() != 0) { results.add(new PartitionOffsetResult(partition, -1, response.error().code(), false)); continue; }
                var data = response.partitionDataMap(group).get(asked.get(i));
                if (data == null) throw new IllegalStateException("the OffsetFetch response does not name partition " + partition);
                int error = data.error.code();
                results.add(error != 0 ? new PartitionOffsetResult(partition, -1, error, false)
                        : data.offset < 0 ? new PartitionOffsetResult(partition, -1, 0, true) : new PartitionOffsetResult(partition, data.offset, 0, false));
            }
            return results;
        }

        @Override public List<WorkloadObservations> reports() {
            var reports = new ArrayList<WorkloadObservations>();
            if (!sends.isEmpty()) reports.add(new ClientOperationReport(sends));
            if (!reads.isEmpty()) reports.add(new ActorReadReport(reads));
            if (!exchanges.isEmpty()) reports.add(new ProtocolExchangeReport(exchanges));
            if (!responses.isEmpty()) reports.add(new ActorWireReport(responses));
            if (!lookups.isEmpty()) reports.add(new CoordinatorDiscoveryReport(lookups, List.of()));
            if (!offsets.isEmpty()) reports.add(new PartitionedOffsetReport(offsets));
            return reports;
        }

        @Override public void close() {
            producers.values().forEach(p -> p.close(Duration.ofSeconds(5)));
            producers.clear();
            wires.values().forEach(Wire::close);
            wires.clear();
        }

        /** What the tool's own consumer receives from the start of every partition up to where the log ended when it looked. */
        private List<ActorReadReport.ObservedRecord> readTopic(ReadIsolation isolation) {
            var config = new Properties();
            config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
            config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
            config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
            config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
            config.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, isolation == ReadIsolation.READ_COMMITTED ? "read_committed" : "read_uncommitted");
            var seen = new ArrayList<ActorReadReport.ObservedRecord>();
            try (var consumer = new KafkaConsumer<byte[], byte[]>(config)) {
                var partitions = consumer.partitionsFor(plan.topic()).stream().map(p -> new TopicPartition(plan.topic(), p.partition())).toList();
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

    /** One plaintext connection with one request in flight: the frames are the Kafka protocol's, the answer is read as it came, nothing is retried or reinterpreted. */
    private static final class Wire implements AutoCloseable {
        private final Socket socket;
        private final DataInputStream in;
        private final OutputStream out;
        private int correlation;

        private Wire(Socket socket) throws IOException { this.socket = socket; this.in = new DataInputStream(socket.getInputStream()); this.out = socket.getOutputStream(); }

        static Wire open(String bootstrapServers, int timeoutMillis) throws IOException {
            var first = bootstrapServers.split(",")[0].trim();
            int colon = first.lastIndexOf(':');
            var socket = new Socket();
            try {
                socket.connect(new InetSocketAddress(first.substring(0, colon), Integer.parseInt(first.substring(colon + 1))), timeoutMillis);
                socket.setTcpNoDelay(true);
                return new Wire(socket);
            } catch (IOException | RuntimeException failed) {
                socket.close();
                throw failed;
            }
        }

        /** A connection to {@code endpoint} that replaces this one. */
        Wire moveTo(String endpoint, int timeoutMillis) throws IOException {
            var next = open(endpoint, timeoutMillis);
            close();
            return next;
        }

        synchronized <R extends AbstractResponse> R call(Class<R> type, ApiKeys api, short version, AbstractRequest.Builder<?> builder, int timeoutMillis) throws IOException {
            var header = new RequestHeader(api, version, "group-client", ++correlation);
            ByteBuffer payload = builder.build(version).serializeWithHeader(header);
            socket.setSoTimeout(timeoutMillis);
            var frame = new byte[payload.remaining()];
            payload.get(frame);
            out.write(new byte[] {(byte) (frame.length >>> 24), (byte) (frame.length >>> 16), (byte) (frame.length >>> 8), (byte) frame.length});
            out.write(frame);
            out.flush();
            int length = in.readInt();
            var body = new byte[length];
            in.readFully(body);
            var buffer = ByteBuffer.wrap(body);
            var responseHeader = ResponseHeader.parse(buffer, api.responseHeaderVersion(version));
            if (responseHeader.correlationId() != header.correlationId()) throw new IOException("the response is not the answer to the request");
            var response = AbstractResponse.parseResponse(api, buffer, version);
            if (!type.isInstance(response)) throw new IOException("unexpected response type " + response.getClass().getSimpleName());
            return type.cast(response);
        }

        @Override public void close() { try { socket.close(); } catch (IOException ignored) { /* released */ } }
    }
}
