// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.requests.MetadataRequest;
import org.apache.kafka.common.requests.MetadataResponse;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.CreateTopicsOptions;
import org.apache.kafka.clients.admin.CreatePartitionsOptions;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.ApiException;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import studio.goodlabs.kafka.kestrel.api.OperationBinding;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorReportContract;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWireAdmission;
import studio.goodlabs.kafka.kestrel.domain.scenario.NativeConsumerAdmission;
import studio.goodlabs.kafka.kestrel.domain.scenario.ProtocolExchangeAdmission;
import studio.goodlabs.kafka.kestrel.domain.scenario.ProducerOutcomeAdmission;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/** All native clients are owned by the run's workload thread; producer callbacks have their own
 * synchronized receipt buffer and may run while the control lane is paused. */
public final class KafkaActorSession implements OperationBinding.Session {
    private static final Duration CLOSE = Duration.ofSeconds(2);
    private static final int DEFAULT_SEND_MILLIS = 120_000;
    private static final int DEFAULT_WIRE_CONNECT_MILLIS = 10_000;
    private static final int MAX_RECORDS = 4096;
    private final ActorWorkload plan;
    private final String seeds;
    private final Map<String, Actor> declarations = new LinkedHashMap<>();
    private final Map<String, Writer> writers = new LinkedHashMap<>();
    private final Map<String, KafkaConsumer<byte[],byte[]>> readers = new LinkedHashMap<>();
    private final Set<String> closed = new HashSet<>();
    private final List<ControlLaneReport.Receipt> controls = new ArrayList<>();
    private final List<ClientOperationReport.Receipt> sends = new ArrayList<>();
    private final List<ProducerOutcomeReport.Receipt> outcomes = new ArrayList<>();
    private final List<NativeConsumerReport.Receipt> polls = new ArrayList<>();
    private final List<NamedLogReadReport.Read> reads = new ArrayList<>();
    private final List<ActorReadReport.Read> actorReads = new ArrayList<>();
    private final List<ActorWireReport.Response> wireResponses = new ArrayList<>();
    // Exact-wire component: sockets carrying stated request fields, owned by this session like every native client.
    private final Map<String, WireConnection> wires = new LinkedHashMap<>();
    private final List<CoordinatorDiscoveryReport.Lookup> lookups = new ArrayList<>();
    private final List<CoordinatorDiscoveryReport.Init> inits = new ArrayList<>();
    private final List<BatchOffsetFetchReport.Receipt> batchOffsets = new ArrayList<>();
    private final List<PartitionedOffsetReport.Receipt> partitionedOffsets = new ArrayList<>();
    private final List<NativeProducerIdentityReport.Observation> identities = new ArrayList<>();
    private final List<ShareCoordinatorReport.Receipt> shares = new ArrayList<>();
    private final List<ProtocolProbeReport.Receipt> probePairs = new ArrayList<>();
    private final Map<String, RawProducer> raws = new LinkedHashMap<>();
    private final Map<ActionId, RawStart> rawStarts = new LinkedHashMap<>();
    private final List<OutstandingRequestReport.Raw> rawReceipts = new ArrayList<>();
    /** A started raw Produce: its action, and once awaited the outcome it ended with, until the connection check completes the receipt. */
    private static final class RawStart {
        final StartRawProduce action; RawProducer.Outcome outcome;
        RawStart(StartRawProduce action) { this.action = action; }
    }
    private final List<OverlappingInitReport.Init> initReceipts = new ArrayList<>();
    private final List<OverlappingInitReport.Probe> probeReceipts = new ArrayList<>();
    private final Map<String, OverlappingInitReport.Init> lastInit = new LinkedHashMap<>();
    private final Map<ActionId, ResolutionState> resolutions = new LinkedHashMap<>();
    private final List<TransactionResolutionReport.Recovery> recoveries = new ArrayList<>();
    private final List<CoordinatorDiscoveryReport.GroupBinding> groupBindings = new ArrayList<>();
    private final List<ProtocolExchangeReport.Receipt> exchanges = new ArrayList<>();
    private final List<BatchProduceReport.Receipt> batches = new ArrayList<>();
    private final List<WireAcksReport.Receipt> acknowledgments = new ArrayList<>();
    private final List<OutstandingRequestReport.Member> memberReceipts = new ArrayList<>();
    private final Map<String, List<Integer>> pipelined = new LinkedHashMap<>();
    private final Map<ActionId, LeaderEpochReport.Capture> epochCaptures = new LinkedHashMap<>();
    private final List<LeaderEpochReport.Capture> captured = new ArrayList<>();
    private final List<LeaderEpochReport.Query> queried = new ArrayList<>();
    /** Operations that outlive their starting action, keyed by that action's ordinal; each stays tracked until its thread has terminated. */
    private final OperationRegistry operations = new OperationRegistry();
    // Native administration: one retained Admin client per actor, owned and closed like every other client.
    private final Map<String, Admin> admins = new LinkedHashMap<>();
    // Classic group members, each owning its consumer on one poll thread; and the partitions the plan has named.
    private final Map<String, GroupMember> members = new LinkedHashMap<>();
    private final Map<String, Integer> bindings = new HashMap<>();
    // Classic group members driven by exact requests; the member identity belongs to the actor, not its socket.
    private final Map<String, GroupWire> groupWires = new LinkedHashMap<>();
    // Classic transactional producers driven by exact requests; identity and sequence belong to the actor.
    private final Map<String, TransactionWire> txnWires = new LinkedHashMap<>();

    /** Builds the group member for an actor from its consumer configuration; replaced only by lifecycle tests. */
    interface MemberFactory { GroupMember create(String id, String topic, Map<String, Object> config); }
    private final MemberFactory memberFactory;
    /** The BeginTransaction actions (by id) whose native initialization runs on an owned operation; see {@link #identityBesideQueuedWork}. */
    private final Set<ActionId> deferredBegins = new HashSet<>();

    public KafkaActorSession(ActorWorkload plan, BootstrapEndpoints endpoints) {
        this(plan, endpoints, (id, topic, config) -> new GroupMember(id, topic,
                MemberConsumer.of(new KafkaConsumer<>(config, new ByteArrayDeserializer(), new ByteArrayDeserializer()))));
    }

    KafkaActorSession(ActorWorkload plan, BootstrapEndpoints endpoints, MemberFactory memberFactory) {
        this.memberFactory = Objects.requireNonNull(memberFactory);
        this.plan = Objects.requireNonNull(plan);
        seeds = endpoints.asBootstrapServers();
        for (var actor : plan.actors()) declarations.put(actor.id(), actor);
        for (int begin : identityBesideQueuedWork(plan.operations())) deferredBegins.add(plan.actions().get(begin - 1).id());
    }
    /**
     * {@code initTransactions()} is synchronous, so an actor that blocks in it cannot reach a checkpoint at which the control lane acts
     * while the identity exchange is outstanding. A plan that begins a transaction, queues work and then reaches a checkpoint declares
     * exactly that shape (the identity is established beside the queued work), so its native initialization runs on an owned operation
     * and the records it queues are held, in order, until the identity exists, which is what the Java client requires before it will send.
     * Every other BeginTransaction initializes synchronously, as before.
     */
    static Set<Integer> identityBesideQueuedWork(List<Action> actions) {
        var begins = new HashSet<Integer>();
        for (int i = 0; i < actions.size(); i++) {
            if (!(actions.get(i) instanceof BeginTransaction b)) continue;
            int next = i + 1;
            boolean queued = false;
            while (next < actions.size() && actions.get(next) instanceof QueueProduce q && q.actor().equals(b.actor())) { queued = true; next++; }
            if (queued && next < actions.size() && actions.get(next) instanceof Checkpoint) begins.add(i + 1);
        }
        return begins;
    }

    /**
     * What an actor may do between a deferred native initialization and the first action that needs the identity. The initialization runs
     * on an owned operation and the records queued beside it are sent, in order, when it completes. Until an action that needs the
     * identity (AwaitAcks, EndTransaction, FailedCommit, AbandonTransaction, ResolveTransaction, ObserveProducerIdentity, ProcessOne)
     * takes its outcome, the actor may only queue more work: a synchronous send, a quiet window, an attempt, a settlement or a second
     * begin would act on a producer whose identity is not yet established, so a plan that does that is refused at admission. The wait for
     * the identity is bounded by the initialization's own bound (max.block.ms); the timeout of the later action applies once it exists.
     */
    static List<String> deferredInitializationProblems(List<Action> actions) {
        var problems = new ArrayList<String>();
        for (int begin : identityBesideQueuedWork(actions)) {
            var actor = ((BeginTransaction) actions.get(begin - 1)).actor();
            for (int i = begin; i < actions.size(); i++) {
                var a = actions.get(i);
                if (a instanceof AwaitAcks x && x.actor().equals(actor) || a instanceof EndTransaction x1 && x1.actor().equals(actor)
                        || a instanceof CommitAttempt x2 && x2.actor().equals(actor) || a instanceof AbandonTransaction x3 && x3.actor().equals(actor)
                        || a instanceof ResolveTransaction x4 && x4.actor().equals(actor)
                        || a instanceof ObserveProducerIdentity x5 && x5.actor().equals(actor) || a instanceof ProcessOne x6 && x6.actor().equals(actor)) break;
                String blocked = a instanceof Produce x ? x.actor() : a instanceof NoAcks x ? x.actor() : a instanceof ProduceAttempt x ? x.actor()
                        : a instanceof SettleTransaction x ? x.actor() : a instanceof BeginTransaction x ? x.actor() : null;
                if (actor.equals(blocked))
                    problems.add("[not implemented] " + actor + " performs " + a.getClass().getSimpleName() + " while its native transaction initialization, queued beside work, is still outstanding; only queueing more work is supported before an action that needs the identity");
            }
        }
        return problems;
    }

    static final class Deadline {
        private final java.util.function.LongSupplier clock;
        private final long started;
        private final long budget;
        Deadline(int millis) { this(millis, System::nanoTime); }
        /** The clock is injectable so the budget can be spent by an observed event rather than by waiting. */
        Deadline(int millis, java.util.function.LongSupplier clock) {
            this.clock = clock;
            this.started = clock.getAsLong();
            this.budget = TimeUnit.MILLISECONDS.toNanos(millis);
        }
        long left() { return Math.max(0, budget - (clock.getAsLong() - started)); }
        Duration remaining() throws TimeoutException, InterruptedException {
            interrupted();
            long left = left();
            if (left == 0) throw new TimeoutException("native operation deadline expired");
            return Duration.ofNanos(left);
        }
        /** What is left of the action's one budget, in whole milliseconds, for a nested request; a spent budget is a failure. */
        int millis() throws TimeoutException, InterruptedException {
            return (int) Math.max(1, Math.min(Integer.MAX_VALUE, remaining().toMillis()));
        }
    }
    private static void interrupted() throws InterruptedException {
        if (Thread.currentThread().isInterrupted()) throw new InterruptedException("native actor interrupted");
    }
    private static void require(boolean ok, String reason) {
        if (!ok) throw new IllegalStateException(reason);
    }
    private static byte[] bytes(String value) { return value == null ? null : value.getBytes(StandardCharsets.UTF_8); }
    private static String text(byte[] value) {
        Objects.requireNonNull(value, "null record value");
        var decoded = new String(value, StandardCharsets.UTF_8);
        require(Arrays.equals(value, bytes(decoded)), "record is not exact UTF-8");
        return decoded;
    }
    /** A fixed partition, or the one a preceding BindPartition named for this plan; the plan admission guarantees the binding exists. */
    private int fixed(ActorWorkload.Record r) {
        if (r.partition() instanceof Fixed f) return f.partition();
        var bound = bindings.get(((Bound) r.partition()).name());
        require(bound != null, "partition binding not established: " + ((Bound) r.partition()).name());
        return bound;
    }

    /** Actual callback order, not submission-order future iteration. */
    private final class Writer {
        final KafkaProducer<byte[],byte[]> producer;
        final List<ControlLaneReport.Ack> callbacks = new ArrayList<>();
        final List<ActorWorkload.Record> submitted = new ArrayList<>();
        int pending;
        /** Transactional identity is established by the first BeginTransaction: InitProducerId is that client's own exchange. */
        final boolean transactional;
        boolean identified;
        boolean inTransaction;
        boolean failed;
        boolean used;
        /** Present for a consume-transform-produce session: the group consumer whose record joins the transaction. */
        GroupInput input;
        Writer(KafkaProducer<byte[],byte[]> producer, boolean transactional) { this.producer = producer; this.transactional = transactional; }
        /** Records queued while the native identity is still being established; sent, in order, when the initialization completes. */
        final DeferredQueue<ActorWorkload.Record> deferral = new DeferredQueue<>();
        /** An owned initialization has been started and its outcome not yet taken by an action that needs the identity. */
        boolean initPending;
        /** Set by the worker once initTransactions and beginTransaction both returned: a later failure is a failure of dispatching the queued work, never of the begin. */
        volatile boolean identityEstablished;
        ActionId initOrdinal;
        /** The one budget of the initialization and of sending the work queued beside it, counted from when it began. */
        Deadline initBudget;
        void queue(String topic, ActorWorkload.Record record) {
            synchronized (this) {
                pending++;
                submitted.add(record);
            }
            if (!deferral.offer(record)) dispatch(topic, record);
        }
        void dispatch(String topic, ActorWorkload.Record record) {
            producer.send(new ProducerRecord<>(topic, fixed(record), bytes(record.key()), bytes(record.value())), (metadata, error) -> {
                synchronized (this) {
                    // Failed callbacks are retained as failures; a successful callback must refer to the submitted entity.
                    boolean valid = metadata != null && topic.equals(metadata.topic()) && fixed(record) == metadata.partition();
                    callbacks.add(new ControlLaneReport.Ack(valid ? metadata.partition() : fixed(record),
                            valid ? metadata.offset() : -1, record.value(), error != null ? error.getClass().getName()
                                    : valid ? "" : "callback entity differs"));
                    notifyAll();
                }
            });
        }
        /**
         * A queued record the client never accepted: its acknowledgement is the refusal, so the settlement of the queue does not wait for a callback that cannot come.
         * {@code notAttempted} marks a record whose dispatch was never tried (an earlier one failed first, or the identity was never established) as against the one
         * whose dispatch threw.
         */
        synchronized void refuse(ActorWorkload.Record record, String error) {
            callbacks.add(new ControlLaneReport.Ack(fixed(record), -1, record.value(), error));
            notifyAll();
        }
        synchronized int submittedCount() { return submitted.size(); }
        /** Waits for the callbacks of the records that were dispatched, so that a refusal recorded after them keeps the order the queue was submitted in. */
        synchronized void awaitCallbacks(int count, int millis) throws Exception {
            var deadline = new Deadline(millis);
            while (callbacks.size() < count) TimeUnit.NANOSECONDS.timedWait(this, deadline.remaining().toNanos());
        }
        synchronized List<ControlLaneReport.Ack> await(int millis) throws Exception {
            require(pending > 0, "no queued operations");
            var deadline = new Deadline(millis);
            while (callbacks.size() < pending) TimeUnit.NANOSECONDS.timedWait(this, deadline.remaining().toNanos());
            interrupted();
            require(callbacks.size() == pending, "queued callbacks differ");
            for (int i=0;i<submitted.size();i++) {
                var expected=submitted.get(i);var actual=callbacks.get(i);
                require(actual.partition()==fixed(expected)&&actual.value().equals(expected.value()),"callback order or entity differs");
            }
            var result = List.copyOf(callbacks);
            callbacks.clear(); submitted.clear(); pending = 0;
            return result;
        }
        synchronized ControlLaneReport.Quiet quiet(ActionId ordinal, String actor, int millis) throws InterruptedException {
            require(pending > 0, "quiet interval requires queued operations");
            long start = System.nanoTime(), budget = TimeUnit.MILLISECONDS.toNanos(millis);
            while (true) {
                interrupted();
                long remaining = budget - (System.nanoTime() - start);
                // a send that completes during the interval is what the receipt reports (whether the experiment allowed it is the definition's judgment); the interval then ends
                if (!callbacks.isEmpty()) return new ControlLaneReport.Quiet(ordinal, actor, Math.max(budget - remaining, 0), callbacks.size());
                if (remaining <= 0) return new ControlLaneReport.Quiet(ordinal, actor, System.nanoTime()-start, callbacks.size());
                TimeUnit.NANOSECONDS.timedWait(this, remaining);
            }
        }
        synchronized boolean drained() { return pending == 0 && callbacks.isEmpty(); }
    }

    private Map<String,Object> common(String id) {
        var config = new HashMap<String,Object>();
        config.put("bootstrap.servers", seeds);
        config.put("client.id", id);
        config.put("security.protocol", "PLAINTEXT");
        return config;
    }
    private KafkaProducer<byte[],byte[]> producer(Actor actor) {
        var config = common(actor.id());
        config.put("acks", "all");
        boolean transactional = actor.role() == Role.TRANSACTIONAL_PRODUCER || actor.role() == Role.GROUP_TRANSACTION;
        config.put("enable.idempotence", actor.role() == Role.IDEMPOTENT_PRODUCER || transactional);
        if (!transactional || actor.maxInflight() != 0) config.put("max.in.flight.requests.per.connection", actor.maxInflight());
        if (transactional) {
            config.put("transactional.id", actor.transactionalId());
            if (actor.transactionTimeoutMillis() != 0) config.put("transaction.timeout.ms", actor.transactionTimeoutMillis());
        }
        config.put("linger.ms", 0);
        config.put("batch.size", 0);
        config.put("compression.type", switch (actor.compression()) {
            case 0 -> "none"; case 1 -> "gzip"; case 2 -> "snappy"; case 3 -> "lz4"; case 4 -> "zstd";
            default -> throw new IllegalArgumentException("unknown compression");
        });
        if (actor.metadataMaxAgeMillis() != 0) config.put("metadata.max.age.ms", actor.metadataMaxAgeMillis());
        // Bound synchronous submission as well as the returned future. The explicit operation
        // deadline remains a wait bound, not an assertion of a Kafka rejection.
        config.put("max.block.ms", submissionBound(actor.id()));
        return new KafkaProducer<>(config, new ByteArraySerializer(), new ByteArraySerializer());
    }
    private int submissionBound(String id) {
        var actor = declarations.get(id);
        if (actor != null && (actor.role() == Role.TRANSACTIONAL_PRODUCER || actor.role() == Role.GROUP_TRANSACTION)) {
            // KafkaProducer's commit, abort and identity calls take no per-call timeout; the producer-wide bound is the
            // longest declared operation, and each action then checks its own deadline when the call returns.
            int longest = 0;
            for (var a : plan.operations()) {
                if (a instanceof Produce p && id.equals(p.actor())) longest = Math.max(longest, p.timeoutMillis());
                if (a instanceof ProduceAttempt p && id.equals(p.actor())) longest = Math.max(longest, p.timeoutMillis());
                if (a instanceof AwaitAcks p && id.equals(p.actor())) longest = Math.max(longest, p.timeoutMillis());
                if (a instanceof EndTransaction p && id.equals(p.actor())) longest = Math.max(longest, Math.max(p.timeoutMillis(), p.retryMillis()));
                if (a instanceof CommitAttempt p && id.equals(p.actor())) longest = Math.max(longest, p.timeoutMillis());
                if (a instanceof ResolveTransaction p && id.equals(p.actor())) longest = Math.max(longest, Math.max(p.produceMillis() + p.produceRetryMillis(), Math.max(p.commitMillis(), p.abortMillis())));
                if (a instanceof RecoverTransaction p && id.equals(p.actor())) longest = Math.max(longest, p.timeoutMillis());
                if (a instanceof AbandonTransaction p && id.equals(p.actor()) && p.attemptAbort()) longest = Math.max(longest, p.timeoutMillis());
            }
            return longest == 0 ? DEFAULT_SEND_MILLIS : longest;
        }
        int millis = DEFAULT_SEND_MILLIS;
        for (var a : plan.operations()) {
            if (a instanceof Produce p && id.equals(p.actor()) && p.timeoutMillis() != 0) millis = Math.min(millis, p.timeoutMillis());
            if (a instanceof ProduceAttempt p && id.equals(p.actor())) millis = Math.min(millis, p.timeoutMillis());
            if (a instanceof AwaitAcks p && id.equals(p.actor())) millis = Math.min(millis, p.timeoutMillis());
        }
        return millis;
    }
    private KafkaConsumer<byte[],byte[]> consumer(String id, ReadIsolation isolation, ResetPolicy reset, int bytes, int metadataMaxAge) {
        return consumer(id, isolation, reset, bytes, metadataMaxAge, "");
    }
    /** A consumer that names a group only to commit and resume under it; it never subscribes, so it is never a member. */
    private KafkaConsumer<byte[],byte[]> consumer(String id, ReadIsolation isolation, ResetPolicy reset, int bytes, int metadataMaxAge, String group) {
        var config = common(id);
        if (!group.isEmpty()) config.put("group.id", group);
        config.put("enable.auto.commit", false);
        config.put("allow.auto.create.topics", false);
        config.put("isolation.level", isolation == ReadIsolation.READ_COMMITTED ? "read_committed" : "read_uncommitted");
        config.put("auto.offset.reset", reset.name().toLowerCase(Locale.ROOT));
        config.put("fetch.max.wait.ms", 500);
        if (bytes != 0) config.put("max.partition.fetch.bytes", bytes);
        if (metadataMaxAge != 0) config.put("metadata.max.age.ms", metadataMaxAge);
        return new KafkaConsumer<>(config, new ByteArrayDeserializer(), new ByteArrayDeserializer());
    }
    private Writer writer(String id) { return Objects.requireNonNull(writers.get(id), "producer not open: " + id); }
    private KafkaConsumer<byte[],byte[]> reader(String id) { return Objects.requireNonNull(readers.get(id), "consumer not open: " + id); }
    private void open(String id) {
        var actor = Objects.requireNonNull(declarations.get(id));
        require(!writers.containsKey(id) && !readers.containsKey(id) && !wires.containsKey(id) && !members.containsKey(id) && !groupWires.containsKey(id) && !txnWires.containsKey(id) && !closed.contains(id), "actor already opened");
        if (actor.role() == Role.WIRE) {
            try { wires.put(id, WireConnection.open(seeds, DEFAULT_WIRE_CONNECT_MILLIS)); }
            catch (java.io.IOException failed) { throw new IllegalStateException("exact-wire connection failed: " + failed.getMessage(), failed); }
            return;
        }
        if (actor.role() == Role.CONSUMER) { openMember(actor); return; }
        if (actor.role() == Role.CLASSIC_TRANSACTION_WIRE) {
            try { txnWires.put(id, new TransactionWire(actor.transactionalId(), plan.topic(), WireConnection.open(seeds, DEFAULT_WIRE_CONNECT_MILLIS))); }
            catch (java.io.IOException failed) { throw new IllegalStateException("exact-wire connection failed: " + failed.getMessage(), failed); }
            return;
        }
        if (actor.role() == Role.CLASSIC_GROUP_WIRE) {
            try { groupWires.put(id, new GroupWire(actor.group(), plan.topic(), WireConnection.open(seeds, DEFAULT_WIRE_CONNECT_MILLIS))); }
            catch (java.io.IOException failed) { throw new IllegalStateException("exact-wire connection failed: " + failed.getMessage(), failed); }
            return;
        }
        require(actor.role() == Role.PRODUCER || actor.role() == Role.IDEMPOTENT_PRODUCER
                || actor.role() == Role.TRANSACTIONAL_PRODUCER || actor.role() == Role.GROUP_TRANSACTION, "unsupported Open role");
        var created = new Writer(producer(actor), actor.role() == Role.TRANSACTIONAL_PRODUCER || actor.role() == Role.GROUP_TRANSACTION);
        if (actor.role() == Role.GROUP_TRANSACTION) {
            try { created.input = groupInput(actor); }
            catch (RuntimeException failure) { closeProducer(created.producer, Duration.ZERO); throw failure; }
        }
        writers.put(id, created);
    }
    /** FindCoordinator v4 exactly as stated: one request naming every key, one response, answers in request order. */
    private void lookup(ActionId ordinal, LookupCoordinator a) throws Exception {
        var wire = Objects.requireNonNull(wires.get(a.actor()), "wire actor not open: " + a.actor());
        if (a.version() == 3) { lookupV3(ordinal, a, wire); return; }
        require(a.version() == 4 && !a.retryRetriable(), "only unretried FindCoordinator v4 is executed");
        var data = new org.apache.kafka.common.message.FindCoordinatorRequestData()
                .setKeyType(a.kind() == studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKind.GROUP
                        ? org.apache.kafka.common.requests.FindCoordinatorRequest.CoordinatorType.GROUP.id()
                        : org.apache.kafka.common.requests.FindCoordinatorRequest.CoordinatorType.TRANSACTION.id())
                .setCoordinatorKeys(a.keys());
        var response = wire.call(org.apache.kafka.common.requests.FindCoordinatorResponse.class,
                org.apache.kafka.common.protocol.ApiKeys.FIND_COORDINATOR, (short) 4,
                new org.apache.kafka.common.requests.FindCoordinatorRequest.Builder(data), "kestrel-wire", a.timeoutMillis());
        var answers = response.coordinators();
        require(answers.size() == a.keys().size(), "coordinator answers differ in number from the keys named");
        var keys = new ArrayList<CoordinatorDiscoveryReport.Key>();
        for (int i = 0; i < answers.size(); i++) {
            var want = a.keys().get(i);
            var got = answers.get(i);
            require(got.key().equals(want), "coordinator answers are not in request order");
            keys.add(got.errorCode() == 0
                    ? new CoordinatorDiscoveryReport.Key(got.key(), 0, got.nodeId(), got.host() + ":" + got.port())
                    : new CoordinatorDiscoveryReport.Key(got.key(), got.errorCode(), -1, ""));
        }
        lookups.add(new CoordinatorDiscoveryReport.Lookup(a.actor(), ordinal, a.kind(), a.version(), 1, List.of(), keys));
    }
    /** The topic an action addresses: its own named topic, or the plan's primary topic. */
    private String addressed(studio.goodlabs.kafka.kestrel.domain.identity.TopicRef topic) { return plan.topicOf(topic); }
    private WireConnection wire(String actor) { return Objects.requireNonNull(wires.get(actor), "wire actor not open: " + actor); }
    /** Replace the retained bootstrap socket with one to the leader the SUT advertises for the partition. */
    private void wireConnect(WireConnect a) throws Exception {
        var current = wire(a.actor());
        var deadline = new Deadline(a.timeoutMillis());
        var address = WireOperations.leaderAddress(current, a.routeTopic().isEmpty() ? plan.topic() : a.routeTopic(), a.partition(), deadline.millis());
        var leader = WireConnection.open(address, deadline.millis());
        current.close();
        wires.put(a.actor(), leader);
    }
    private void shareCoordinatorLookup(ActionId ordinal, ShareCoordinatorLookup a) throws Exception {
        shares.add(WireOperations.shareCoordinator(wire(a.actor()), ordinal, a));
    }
    private void protocolProbePair(ActionId ordinal, ProtocolProbePair a) throws Exception {
        var receipt = ProtocolProbe.run(wire(a.actor()), ordinal, a, new Deadline(a.timeoutMillis()));
        ActorReportContract.validateProbe(a, receipt);
        probePairs.add(receipt);
    }
    private void wireMetadata(ActionId ordinal, WireMetadata a) throws Exception {
        var receipt = WireOperations.metadata(wire(a.actor()), ordinal, a);
        ProtocolExchangeAdmission.validate(Map.of(ordinal, a), Optional.of(new ProtocolExchangeReport(List.of(receipt))));
        exchanges.add(receipt);
    }
    /**
     * Exact v12 Metadata requests pipelined on one retained connection. SEND writes every request without reading, QUIET proves the
     * socket stayed silent for the window, DRAIN reads one response per request in arrival order. Nothing is retried or repaired.
     */
    private void metadataPipeline(ActionId ordinal, MetadataPipeline a) throws Exception {
        var connection = wire(a.actor());
        ProtocolExchangeReport.Pipeline receipt;
        switch (a.mode()) {
            case SEND -> {
                var sent = new ArrayList<Integer>();
                for (var topic : a.topics()) sent.add(connection.send(ApiKeys.METADATA, (short) 12,
                        new MetadataRequest.Builder(List.of(topic), false, (short) 12, (short) 12), "kestrel-wire", a.timeoutMillis()));
                pipelined.put(a.actor(), List.copyOf(sent));
                receipt = new ProtocolExchangeReport.Pipeline(a.actor(), ordinal, sent, List.of(), Optional.empty());
            }
            case QUIET -> receipt = new ProtocolExchangeReport.Pipeline(a.actor(), ordinal, List.of(), List.of(), Optional.of(connection.quiet(a.timeoutMillis())));
            case DRAIN -> {
                var responses = new ArrayList<ProtocolExchangeReport.Response>();
                var deadline = new Deadline(a.timeoutMillis());
                for (int i = 0; i < a.topics().size(); i++) {
                    var read = connection.receive(MetadataResponse.class, ApiKeys.METADATA, (short) 12, deadline.millis());
                    var metadata = (MetadataResponse) read[1];
                    responses.add(new ProtocolExchangeReport.Response((Integer) read[0], metadata.data().topics().stream().findFirst()
                            .orElseThrow(() -> new IllegalStateException("pipelined Metadata response names no topic")).name()));
                }
                pipelined.remove(a.actor());
                receipt = new ProtocolExchangeReport.Pipeline(a.actor(), ordinal, List.of(), responses, Optional.empty());
            }
            default -> throw new IllegalArgumentException("unknown pipeline mode");
        }
        exchanges.add(receipt);
    }
    /**
     * The leader epoch the cluster advertises for a partition, read by exact Metadata until it has advanced by the declared increment
     * over a prior capture (or immediately, for the first). The receipt is the client's claim; the host's topology witnesses judge it.
     */
    private void captureLeaderEpoch(ActionId ordinal, CaptureLeaderEpoch a) throws Exception {
        var wire = wire(a.actor());
        int required = 0;
        if (a.prior().isPresent()) {
            var prior = Objects.requireNonNull(epochCaptures.get(a.prior().get().id()), "no epoch capture at " + a.prior().get());
            required = prior.epoch() + a.increment();
        }
        var deadline = new Deadline(a.timeoutMillis());
        while (true) {
            var read = WireOperations.leaderEpoch(wire, plan.topic(), a.partition(), deadline.millis());
            deadline.remaining(); // an answer that arrives after the action's budget is late, not a capture
            if ((Integer) read[1] >= required && (Integer) read[0] >= 0) {
                var capture = new LeaderEpochReport.Capture(a.actor(), ordinal, a.partition(), (Integer) read[0], (Integer) read[1], (String) read[2]);
                epochCaptures.put(ordinal, capture);
                captured.add(capture);
                return;
            }
            deadline.remaining();
            Thread.sleep(100);
        }
    }
    /** Exact OffsetForLeaderEpoch on the retained leader route and on a fresh socket to the advertised leader; both answers are the receipt. */
    private void epochEndOffset(ActionId ordinal, EpochEndOffset a) throws Exception {
        var current = Objects.requireNonNull(epochCaptures.get(a.current().id()), "no epoch capture at " + a.current().id());
        var requested = Objects.requireNonNull(epochCaptures.get(a.requested().id()), "no epoch capture at " + a.requested().id());
        var retained = wire(a.actor());
        var deadline = new Deadline(a.timeoutMillis());
        var selected = WireOperations.epochEndOffset(retained, plan.topic(), a.partition(), current.epoch(), requested.epoch(), deadline.millis());
        var address = WireOperations.leaderAddress(retained, plan.topic(), a.partition(), deadline.millis());
        LeaderEpochReport.Result direct;
        try (var fresh = WireConnection.open(address, deadline.millis())) {
            direct = WireOperations.epochEndOffset(fresh, plan.topic(), a.partition(), current.epoch(), requested.epoch(), deadline.millis());
        }
        queried.add(new LeaderEpochReport.Query(a.actor(), ordinal, current.epoch(), requested.epoch(), selected, direct));
    }
    /**
     * Exact FindCoordinator v3 for one key. When the plan declares a retry, only the coordinator's own retriable answers (load in
     * progress, not available) are repeated within the deadline, and every one is recorded in the receipt.
     */
    private void lookupV3(ActionId ordinal, LookupCoordinator a, WireConnection wire) throws Exception {
        var want = a.keys().get(0);
        var deadline = new Deadline(a.timeoutMillis());
        var preceding = new ArrayList<Integer>();
        while (true) {
            var data = new org.apache.kafka.common.message.FindCoordinatorRequestData()
                    .setKeyType(a.kind() == studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKind.GROUP
                            ? org.apache.kafka.common.requests.FindCoordinatorRequest.CoordinatorType.GROUP.id()
                            : org.apache.kafka.common.requests.FindCoordinatorRequest.CoordinatorType.TRANSACTION.id())
                    .setKey(want);
            var response = wire.call(org.apache.kafka.common.requests.FindCoordinatorResponse.class,
                    org.apache.kafka.common.protocol.ApiKeys.FIND_COORDINATOR, (short) 3,
                    new org.apache.kafka.common.requests.FindCoordinatorRequest.Builder(data), "kestrel-wire", deadline.millis());
            int error = response.data().errorCode();
            if (a.retryRetriable() && (error == 14 || error == 15)) {
                preceding.add(error);
                deadline.remaining();
                Thread.sleep(100);
                continue;
            }
            var key = error == 0
                    ? new CoordinatorDiscoveryReport.Key(want, 0, response.data().nodeId(), response.data().host() + ":" + response.data().port())
                    : new CoordinatorDiscoveryReport.Key(want, error, -1, "");
            lookups.add(new CoordinatorDiscoveryReport.Lookup(a.actor(), ordinal, a.kind(), 3, preceding.size() + 1, preceding, List.of(key)));
            return;
        }
    }
    private CoordinatorDiscoveryReport.Key lookedUp(String actor, ActionId ordinal, String key) {
        var lookup = lookups.stream().filter(l -> l.actor().equals(actor) && l.action().equals(ordinal)).findFirst()
                .orElseThrow(() -> new IllegalStateException("no coordinator lookup by " + actor + " at " + ordinal));
        var found = lookup.key(key);
        require(found.error() == 0, "the lookup named no coordinator for " + key);
        return found;
    }
    /** An exact InitProducerId v1 on a new socket to the endpoint the lookup advertised, or to a broker it did not. */
    private void initAtCoordinator(ActionId ordinal, InitAtCoordinator a) throws Exception {
        var key = lookedUp(a.actor(), a.lookup().id(), a.key());
        int node = key.node();
        String endpoint = key.endpoint();
        var deadline = new Deadline(a.timeoutMillis());
        if (a.route() == studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorRoute.OTHER) {
            var directory = WireOperations.brokers(wire(a.actor()), deadline.millis());
            var other = directory.entrySet().stream().filter(e -> e.getKey() != key.node()).findFirst()
                    .orElseThrow(() -> new IllegalStateException("the directory names no broker other than the coordinator"));
            require(directory.size() == 2, "the other route is unambiguous only in a two-broker directory");
            node = other.getKey();
            endpoint = other.getValue();
        }
        int error;
        try (var fresh = WireConnection.open(endpoint, deadline.millis())) { error = WireOperations.initAt(fresh, a.key(), deadline.millis()); }
        inits.add(new CoordinatorDiscoveryReport.Init(a.actor(), ordinal, a.lookup().id(), a.key(), node, error, endpoint));
    }
    /** Move a group member's socket to the coordinator another actor's lookup advertised. */
    private void bindGroupCoordinator(ActionId ordinal, BindGroupCoordinator a) throws Exception {
        var group = declarations.get(a.actor()).group();
        var key = lookedUp(a.lookupActor(), a.lookup().id(), group);
        groupWire(a.actor()).rebind(key.endpoint(), a.timeoutMillis());
        groupBindings.add(new CoordinatorDiscoveryReport.GroupBinding(a.actor(), ordinal, a.lookupActor(), a.lookup().id(), group, key.node(), key.endpoint()));
    }
    /** One OffsetCommit or OffsetFetch naming several partitions, on the bound coordinator connection; what each partition answered is the receipt, judged by the plan's oracle. */
    private void partitionedOffsets(ActionId ordinal, String actor, List<studio.goodlabs.kafka.kestrel.domain.kafka.PartitionOffsetResult> checks, boolean commit, int timeoutMillis) throws Exception {
        var member = groupWire(actor);
        var results = commit ? member.commitPartitions(checks, timeoutMillis) : member.fetchPartitions(checks, timeoutMillis);
        partitionedOffsets.add(new PartitionedOffsetReport.Receipt(actor, ordinal, results));
    }
    /** An exact batched OffsetFetch on the coordinator connection of a bound group member; the answers are the receipt, in the declared order. */
    private void batchOffsetFetch(ActionId ordinal, BatchOffsetFetch a) throws Exception {
        var results = groupWire(a.actor()).batchFetch(a.groups(),
                plan.topic(), a.partition(), a.timeoutMillis());
        batchOffsets.add(new BatchOffsetFetchReport.Receipt(a.actor(), ordinal, results));
    }
    /**
     * A pending transactional offset: the transaction actor enrols the group (AddOffsetsToTxn at its own coordinator) and commits the
     * offset (TxnOffsetCommit on the group actor's coordinator connection), both with its real producer identity.
     */
    private void stageTransactionalOffset(ActionId ordinal, StageTransactionalOffset a) throws Exception {
        var txn = txnWire(a.transactionActor());
        var group = groupWire(a.groupActor());
        var deadline = new Deadline(a.timeoutMillis());
        int add = txn.addOffsets(groupId(a.groupActor()), deadline.millis());
        int commit = add == 0 ? txn.commitOffset(group.connection(), groupId(a.groupActor()), a.offset(), deadline.millis()) : -1;
        outcomes.add(new ProducerOutcomeReport.StagedOffset(a.transactionActor(), ordinal, a.groupActor(), txn.producerId(), txn.epoch(), add, Math.max(commit, 0)));
    }
    private String groupId(String actor) { return declarations.get(actor).group(); }
    /** RequireStable OffsetFetch on the group member's coordinator connection; unstable replies are retried only when the plan says so. */
    private void stableOffsetFetch(ActionId ordinal, StableOffsetFetch a) throws Exception {
        var group = groupWire(a.actor());
        var deadline = new Deadline(a.timeoutMillis());
        int attempts = 0;
        while (true) {
            attempts++;
            var read = group.fetchStable(deadline.millis());
            if (a.retryUnstable() && read[1] == 88) { deadline.remaining(); Thread.sleep(100); continue; }
            outcomes.add(new ProducerOutcomeReport.StableOffset(a.actor(), ordinal, (int) read[0], (int) read[1],
                    read[1] == 0 && read[0] == 0 ? OptionalLong.of(read[2]) : OptionalLong.empty(), attempts));
            return;
        }
    }
    /** What one ResolveTransaction and its later settlement observed; the receipt is built from it when the reports are taken. */
    private static final class ResolutionState {
        final String actor; final ActionId ordinal; final ResolveTransaction policy;
        boolean produced; String produceError = ""; boolean commitAttempted; boolean committed; String commitError = "";
        boolean abortAttempted; String abortError = ""; Optional<ActionId> settlement = Optional.empty();
        ResolutionState(String actor, ActionId ordinal, ResolveTransaction policy) { this.actor = actor; this.ordinal = ordinal; this.policy = policy; }
    }
    /**
     * Resolve an open native transaction within the declared budgets: an optional final Produce (waiting its produce and retry
     * budgets), then a commit that is retried, when the plan says so, until its budget ends. The outcome is the client's own and is
     * judged against independently witnessed logs; a failed commit leaves the abort to the later settlement.
     */
    private void resolveTransaction(ActionId ordinal, ResolveTransaction a) throws Exception {
        var w = identifiedWriter(a.actor());
        require(w.transactional && w.inTransaction && w.drained(), "ResolveTransaction needs an open transaction with no outstanding callbacks");
        var state = new ResolutionState(a.actor(), ordinal, a);
        state.produced = a.lastRecord().isPresent();
        if (state.produced) {
            var record = a.lastRecord().get();
            try {
                w.producer.send(new ProducerRecord<>(plan.topic(), fixed(record), bytes(record.key()), bytes(record.value())))
                        .get(a.produceMillis() + (long) a.produceRetryMillis(), TimeUnit.MILLISECONDS);
            } catch (ExecutionException failure) { state.produceError = failure.getCause().getClass().getName(); }
            catch (TimeoutException | KafkaException failure) { state.produceError = failure.getClass().getName(); }
        }
        state.commitAttempted = state.produceError.isEmpty();
        if (state.commitAttempted) {
            var deadline = new Deadline(a.commitMillis());
            while (true) {
                try { if (w.input != null) w.input.stage(w.producer); w.producer.commitTransaction(); state.committed = true; state.commitError = ""; break; }
                catch (KafkaException failure) {
                    state.commitError = failure.getClass().getName();
                    if (a.retryCommit() && failure instanceof RetriableException && deadline.left() > 0) continue;
                    break;
                }
            }
        }
        if (state.committed) { w.inTransaction = false; if (w.input != null) w.input.ended(true); }
        resolutions.put(ordinal, state);
    }
    /** Abort the transaction an earlier resolution did not commit, after any declared restoration; a committed result is a no-op. */
    private void settleTransaction(ActionId ordinal, SettleTransaction a) throws Exception {
        var state = Objects.requireNonNull(resolutions.get(a.prior().id()), "no resolution at " + a.prior());
        require(state.actor.equals(a.actor()) && state.settlement.isEmpty(), "settlement names another actor or repeats");
        state.settlement = Optional.of(ordinal);
        if (state.committed) return;
        var w = writer(a.actor());
        state.abortAttempted = true;
        try { w.producer.abortTransaction(); w.inTransaction = false; w.failed = false; if (w.input != null) w.input.ended(false); }
        catch (KafkaException failure) { state.abortError = failure.getClass().getName(); }
    }
    /** A fresh producer reuses the original transaction ID only when the original did not commit; a committed original is skipped. */
    private void recoverTransaction(ActionId ordinal, RecoverTransaction a) throws Exception {
        var prior = Objects.requireNonNull(resolutions.get(a.prior().id()), "no resolution at " + a.prior());
        require(prior.actor.equals(a.priorActor()), "recovery names another prior actor");
        boolean skipped = prior.committed;
        java.util.Optional<String> consumed = java.util.Optional.empty();
        if (!skipped) {
            var actor = declarations.get(a.actor());
            var producer = producer(actor);
            GroupInput input = null;
            try {
                producer.initTransactions();
                producer.beginTransaction();
                var deadline = new Deadline(a.timeoutMillis());
                if (a.record().isPresent()) {
                    var record = a.record().get();
                    producer.send(new ProducerRecord<>(plan.topic(), fixed(record), bytes(record.key()), bytes(record.value()))).get(a.timeoutMillis(), TimeUnit.MILLISECONDS);
                } else {
                    // A consume-transform-produce session reprocesses its input under the same transactional ID.
                    input = groupInput(actor);
                    var record = input.consume(deadline);
                    consumed = java.util.Optional.of(record.value() == null ? "" : new String(record.value(), StandardCharsets.UTF_8));
                    producer.send(new ProducerRecord<>(plan.topic(), 0, null, bytes(a.output()))).get(deadline.remaining().toMillis(), TimeUnit.MILLISECONDS);
                    input.stage(producer);
                }
                producer.commitTransaction();
            } finally {
                try { closeProducer(producer, Duration.ofSeconds(2)); } finally { if (input != null) input.close(); }
            }
        }
        require(closed.add(a.actor()), "actor closed twice");
        recoveries.add(new TransactionResolutionReport.Recovery(a.actor(), ordinal, a.prior().id(), skipped, !skipped, consumed));
    }
    /**
     * An exact InitProducerId left outstanding on its own thread, so a held response does not block the control lane that must
     * release it. AwaitTransactionInit joins it; a rejected response adopts no identity, and only the answer is the receipt.
     */
    private void startTransactionInit(ActionId ordinal, StartTransactionInit a) {
        var wire = txnWire(a.actor());
        operations.launch(ordinal, a.actor(), "kestrel-txn-init-" + a.actor(), () -> wire.init(3, 60_000, a.timeoutMillis()), wire::close, a.timeoutMillis());
    }
    private void awaitTransactionInit(ActionId ordinal, AwaitTransactionInit a) throws Exception {
        var tracked = Objects.requireNonNull(operations.get(a.start().id()), "no outstanding initialization at " + a.start().id());
        require(tracked.managed().owner().equals(a.actor()), "await names another actor");
        // The record is dropped only once the result is in and the worker has terminated; a timeout leaves it tracked for cleanup.
        int error = (Integer) tracked.op().await(tracked.timeoutMillis() + 5_000L);
        operations.release(a.start().id());
        var wire = txnWire(a.actor());
        var receipt = new OverlappingInitReport.Init(a.actor(), ordinal, a.start().id(), error,
                error == 0 ? OptionalLong.of(wire.producerId()) : OptionalLong.empty(), error == 0 ? OptionalInt.of(wire.epoch()) : OptionalInt.empty());
        initReceipts.add(receipt);
        lastInit.put(a.actor(), receipt);
    }
    /** With only the identity an older initialization actually returned, probe enrol, Produce and commit; a rejected initialization sends nothing. */
    private void probeSuperseded(ActionId ordinal, ProbeSupersededTransaction a) throws Exception {
        var init = Objects.requireNonNull(lastInit.get(a.actor()), "no initialization receipt for " + a.actor());
        var codes = new ArrayList<Integer>();
        if (init.error() == 0) {
            var wire = txnWire(a.actor());
            var deadline = new Deadline(a.timeoutMillis());
            codes.add(wire.enrol(deadline.millis()));
            codes.add(wire.produce(a.value(), deadline.millis()));
            codes.add(wire.end(true, 0, 3, deadline.millis()));
        }
        probeReceipts.add(new OverlappingInitReport.Probe(a.actor(), ordinal, codes));
    }
    /**
     * The producer ID and epoch the native client itself holds, read by {@link ProducerIdentityProbe}, the one place that reaches into
     * the client's internals. It is the client's own claim; the broker trace and the state witnesses judge it.
     */
    private void observeProducerIdentity(ActionId ordinal, ObserveProducerIdentity a) throws Exception {
        var w = identifiedWriter(a.actor());
        require(w.transactional && w.identified, "ObserveProducerIdentity needs a transactional producer that has initialized");
        var identity = ProducerIdentityProbe.read(w.producer);
        identities.add(new NativeProducerIdentityReport.Observation(a.actor(), ordinal, identity.producerId(), identity.epoch()));
    }
    /**
     * An exact-wire response as the client received it (#455): the error code(s) read from the response and the offset it answered, never
     * the plan's expectation. The engine judges the report; a plan that expected another answer is Failed there, not here.
     */
    private void wireResponse(ActionId ordinal, Action action, ActorWireReport.Kind kind, OptionalLong offset, int... errors) {
        wireResponse(ordinal, action, kind, offset, Optional.empty(), errors);
    }
    private void wireResponse(ActionId ordinal, Action action, ActorWireReport.Kind kind, OptionalLong offset, Optional<ActorWireReport.Response.Identity> identity, int... errors) {
        var codes = new ArrayList<Integer>();
        for (int error : errors) codes.add(error);
        var response = new ActorWireReport.Response(ordinal, kind, codes, offset, identity);
        ActorWireAdmission.validate(Map.of(ordinal, action), List.of(response));
        wireResponses.add(response);
    }
    private void wireProduce(ActionId ordinal, WireProduce a) throws Exception {
        int error = WireOperations.produce(wire(a.actor()), addressed(a.topic()), a);
        wireResponse(ordinal, a, ActorWireReport.Kind.PRODUCE, OptionalLong.empty(), error);
    }
    private void wireListOffset(ActionId ordinal, WireListOffset a) throws Exception {
        var result = WireOperations.listOffset(wire(a.actor()), addressed(a.topic()), a.partition(), a.version(), a.timestamp(), -1, a.timeoutMillis());
        wireResponse(ordinal, a, ActorWireReport.Kind.LIST_OFFSET, result[1] >= 0 ? OptionalLong.of(result[1]) : OptionalLong.empty(), (int) result[0]);
    }
    private void wirePartitionRead(ActionId ordinal, WirePartitionRead a) throws Exception {
        int error = a.operation() == PartitionReadOperation.FETCH ? WireOperations.fetch(wire(a.actor()), addressed(a.topic()), a)
                : (int) WireOperations.listOffset(wire(a.actor()), addressed(a.topic()), a.partition(), a.version(), -1L, a.currentEpoch(), a.timeoutMillis())[0];
        wireResponse(ordinal, a, ActorWireReport.Kind.PARTITION_READ, OptionalLong.empty(), error);
    }
    private Admin admin(String actor, int timeoutMillis) {
        return admins.computeIfAbsent(actor, id -> {
            var config = common(id);
            config.put("default.api.timeout.ms", timeoutMillis);
            config.put("request.timeout.ms", Math.min(timeoutMillis, 30_000));
            return Admin.create(config);
        });
    }
    /** The Kafka error a per-resource future completed with: zero on success, the client's mapping otherwise. */
    private static int outcome(KafkaFuture<?> future, Deadline budget) throws Exception {
        try { future.get(budget.millis(), TimeUnit.MILLISECONDS); return 0; }
        catch (ExecutionException failure) {
            var cause = failure.getCause();
            if (cause instanceof org.apache.kafka.common.errors.TimeoutException || !(cause instanceof ApiException))
                throw failure;
            var errors = Errors.forException(cause);
            require(errors != Errors.UNKNOWN_SERVER_ERROR, "unmapped administration failure: " + cause.getClass().getName());
            return errors.code();
        }
    }
    private void adminReceipt(ActionId ordinal, Action action, String actor, List<ProtocolExchangeReport.Verdict> verdicts) {
        var receipt = new ProtocolExchangeReport.Admin(actor, ordinal, verdicts, ProtocolExchangeReport.Route.NATIVE, OptionalInt.empty());
        ProtocolExchangeAdmission.validate(Map.of(ordinal, action), Optional.of(new ProtocolExchangeReport(List.of(receipt))));
        exchanges.add(receipt);
    }
    /** One native multi-resource CreateTopics, never split per topic; each resource's own verdict is reported. */
    private void createTopics(ActionId ordinal, CreateTopics a) throws Exception {
        var admin = admin(a.actor(), a.timeoutMillis());
        var budget = new Deadline(a.timeoutMillis());
        var topics = a.topics().stream().map(t -> new NewTopic(t.topic(), Optional.of(t.partitions()), Optional.<Short>empty())).toList();
        var result = admin.createTopics(topics, new CreateTopicsOptions().validateOnly(a.validateOnly()).timeoutMs(budget.millis()));
        var verdicts = new ArrayList<ProtocolExchangeReport.Verdict>();
        for (var t : a.topics()) verdicts.add(new ProtocolExchangeReport.Verdict(t.topic(), outcome(result.values().get(t.topic()), budget), Optional.empty()));
        adminReceipt(ordinal, a, a.actor(), verdicts);
    }
    private void topicAdmin(ActionId ordinal, TopicAdmin a) throws Exception {
        require(a.route() == AdminRoute.NATIVE, "only native administration is executed");
        var admin = admin(a.actor(), a.timeoutMillis());
        var budget = new Deadline(a.timeoutMillis());
        var verdicts = new ArrayList<ProtocolExchangeReport.Verdict>();
        switch (a.kind()) {
            case CREATE -> {
                var topics = a.resources().stream().map(r -> new NewTopic(r.topic(), Optional.of(r.partitions()), Optional.<Short>empty())).toList();
                var result = admin.createTopics(topics, new CreateTopicsOptions().validateOnly(a.validateOnly()).timeoutMs(budget.millis()));
                for (var r : a.resources()) verdicts.add(new ProtocolExchangeReport.Verdict(r.topic(), outcome(result.values().get(r.topic()), budget), Optional.empty()));
            }
            case DELETE -> {
                var result = admin.deleteTopics(a.resources().stream().map(TopicAdminResource::topic).toList(),
                        new org.apache.kafka.clients.admin.DeleteTopicsOptions().timeoutMs(budget.millis()));
                for (var r : a.resources()) verdicts.add(new ProtocolExchangeReport.Verdict(r.topic(), outcome(result.topicNameValues().get(r.topic()), budget), Optional.empty()));
            }
            case EXPAND -> {
                var counts = new LinkedHashMap<String, NewPartitions>();
                for (var r : a.resources()) counts.put(r.topic(), NewPartitions.increaseTo(r.partitions()));
                var result = admin.createPartitions(counts, new CreatePartitionsOptions().validateOnly(a.validateOnly()).timeoutMs(budget.millis()));
                for (var r : a.resources()) verdicts.add(new ProtocolExchangeReport.Verdict(r.topic(), outcome(result.values().get(r.topic()), budget), Optional.empty()));
            }
            case SET_CONFIG -> {
                var changes = new LinkedHashMap<ConfigResource, Collection<AlterConfigOp>>();
                for (var r : a.resources()) changes.put(new ConfigResource(ConfigResource.Type.TOPIC, r.topic()),
                        List.of(new AlterConfigOp(new ConfigEntry(r.configKey(), r.configValue()), AlterConfigOp.OpType.SET)));
                var result = admin.incrementalAlterConfigs(changes, new org.apache.kafka.clients.admin.AlterConfigsOptions().validateOnly(a.validateOnly()).timeoutMs(budget.millis()));
                for (var r : a.resources()) verdicts.add(new ProtocolExchangeReport.Verdict(r.topic(),
                        outcome(result.values().get(new ConfigResource(ConfigResource.Type.TOPIC, r.topic())), budget), Optional.empty()));
            }
            case DESCRIBE_CONFIG -> {
                var resources = a.resources().stream().map(r -> new ConfigResource(ConfigResource.Type.TOPIC, r.topic())).toList();
                var result = admin.describeConfigs(resources, new org.apache.kafka.clients.admin.DescribeConfigsOptions().timeoutMs(budget.millis()));
                for (var r : a.resources()) {
                    var key = new ConfigResource(ConfigResource.Type.TOPIC, r.topic());
                    int error = outcome(result.values().get(key), budget);
                    var entry = error != 0 ? null : result.values().get(key).get().get(r.configKey());
                    verdicts.add(new ProtocolExchangeReport.Verdict(r.topic(), error, error != 0 ? Optional.empty() : Optional.of(entry == null || entry.value() == null ? "" : entry.value())));
                }
            }
        }
        adminReceipt(ordinal, a, a.actor(), verdicts);
    }
    private void openMember(Actor actor) {
        var config = common(actor.id());
        config.put("group.id", actor.group());
        // A plan that commits explicitly owns every OffsetCommit; background commits would add requests it never declared.
        config.put("enable.auto.commit", plan.operations().stream().noneMatch(x -> x instanceof CommitConsumed));
        config.put("auto.commit.interval.ms", 1000);
        // Static membership and its timing are the client's own settings, stated by the plan.
        if (!actor.instanceId().isEmpty()) config.put("group.instance.id", actor.instanceId());
        if (actor.sessionTimeoutMillis() != 0) config.put("session.timeout.ms", actor.sessionTimeoutMillis());
        if (actor.heartbeatMillis() != 0) config.put("heartbeat.interval.ms", actor.heartbeatMillis());
        config.put("allow.auto.create.topics", false);
        config.put("auto.offset.reset", "earliest");
        config.put("fetch.max.wait.ms", 500);
        if (actor.cooperative()) config.put("partition.assignment.strategy", org.apache.kafka.clients.consumer.CooperativeStickyAssignor.class.getName());
        var member = memberFactory.create(actor.id(), plan.topic(), config);
        members.put(actor.id(), member);
        member.start();
    }
    GroupMember member(String id) { return Objects.requireNonNull(members.get(id), "group member not open: " + id); }
    /**
     * Wait until the named members hold disjoint, non-empty assignments that together cover the declared number of partitions (the request's stop condition),
     * then report what each holds. How many each must hold and which they are is the definition's statement of the ownership, never this wait's.
     */
    private void awaitAssignment(ActionId ordinal, AwaitAssignment a) throws Exception {
        var deadline = new Deadline(a.timeoutMillis());
        var first = member(a.actors().get(0));
        // The members' views change under their own monitors, so the joint condition is re-checked on a short bound while one of them is waited on.
        while (!covers(a)) {
            long left = deadline.left() / 1_000_000;
            if (left <= 0) break; // the deadline arrived first: what each member holds is reported, and the definition's statement judges whether it is the coverage required
            first.awaitOrDeadline(() -> covers(a), Math.min(left, 50));
        }
        var report = new ArrayList<ControlLaneReport.Member>();
        for (var actor : a.actors()) report.add(new ControlLaneReport.Member(actor, member(actor).assignment()));
        controls.add(new ControlLaneReport.Assignment(ordinal, report));
    }
    private boolean covers(AwaitAssignment a) {
        var all = new TreeSet<Integer>();
        int total = 0;
        for (var actor : a.actors()) {
            var owned = member(actor).assignment();
            if (owned.isEmpty()) return false;
            total += owned.size();
            all.addAll(owned);
        }
        return all.size() == total && total == a.partitions();
    }
    private void bindPartition(ActionId ordinal, BindPartition a) {
        var owned = member(a.actor()).assignment();
        require(owned.size() == 1 && bindings.putIfAbsent(a.name(), owned.get(0)) == null, "a binding needs exactly one owned partition and a new name");
        controls.add(new ControlLaneReport.PartitionBinding(ordinal, a.actor(), a.name(), owned));
    }
    /** Wait until the consumer has received every declared value (the stop condition), then report what it has received and the errors it has seen. */
    private void awaitValues(ActionId ordinal, AwaitValues a) throws Exception {
        var m = member(a.actor());
        // a deadline that arrives first still reports what the member received: whether that is the required set is the definition's statement
        m.awaitOrDeadline(() -> m.received().containsAll(a.values()), a.timeoutMillis());
        controls.add(new ControlLaneReport.Values(ordinal, a.actor(), m.received(), m.errorsSoFar()));
    }
    /** Report the revocation callbacks the member has seen so far; whether they were the required ones is the definition's statement. */
    private void checkRevocations(ActionId ordinal, CheckRevocations a) {
        controls.add(new ControlLaneReport.Revocations(ordinal, a.actor(), member(a.actor()).revocationsSoFar()));
    }
    /**
     * An exact group request that carries one member's identity on another actor's coordinator connection. An outstanding request
     * runs on its own thread so the actor returns while the response is still withheld; AwaitMemberRequest joins it. The receipt
     * is the client's own observation of the response, never evidence of group state.
     */
    private void memberRequest(ActionId ordinal, MemberRequest a) throws Exception {
        var on = groupWire(a.actor());
        var owner = groupWire(a.memberActor());
        String id = owner.memberId();
        int generation = a.operation() == MemberOperation.HEARTBEAT ? groupWire(a.generationActor()).generation() : -1;
        java.util.concurrent.Callable<OutstandingRequestReport.Member> work = () -> {
            var joined = new String[2];
            int error = switch (a.operation()) {
                case JOIN -> on.joinNamed(id, a.actor().equals(a.memberActor()), a.timeoutMillis(), joined);
                case HEARTBEAT -> on.heartbeatNamed(id, generation, a.timeoutMillis());
                case LEAVE -> on.leaveNamed(id, a.timeoutMillis());
            };
            boolean joinedOk = a.operation() == MemberOperation.JOIN && error == 0;
            return new OutstandingRequestReport.Member(a.actor(), ordinal, id,
                    a.operation() == MemberOperation.HEARTBEAT ? OptionalInt.of(generation) : OptionalInt.empty(), error,
                    joinedOk ? joined[0] : "", joinedOk ? OptionalInt.of(Integer.parseInt(joined[1])) : OptionalInt.empty());
        };
        if (!a.outstanding()) { memberReceipts.add(work.call()); return; }
        operations.launch(ordinal, a.actor(), "kestrel-member-request-" + a.actor(), work, on::close, a.timeoutMillis());
    }
    /** The native producer is opened as usual; the raw half is a bootstrap connection that only learns the leader. */
    private void openRawProducer(OpenRawProducer a) throws Exception {
        open(a.actor());
        try { raws.put(a.actor(), new RawProducer(WireConnection.open(seeds, DEFAULT_WIRE_CONNECT_MILLIS))); }
        catch (java.io.IOException failed) { throw new IllegalStateException("raw producer connection failed: " + failed.getMessage(), failed); }
    }
    private RawProducer raw(String actor) { return Objects.requireNonNull(raws.get(actor), "raw producer not open: " + actor); }
    /** Send one raw Produce on its own connection to the leader, on its own thread so the actor returns while it is outstanding. */
    private void startRawProduce(ActionId ordinal, StartRawProduce a) throws Exception {
        var raw = raw(a.actor());
        var connection = raw.connectTo(WireOperations.leaderAddress(raw.bootstrap(), plan.topic(), a.partition(), a.timeoutMillis()), a.timeoutMillis());
        rawStarts.put(ordinal, new RawStart(a));
        operations.launch(ordinal, a.actor(), "kestrel-raw-produce-" + a.actor(),
                () -> raw.produce(connection, plan.topic(), a.partition(), a.value(), a.requestMillis(), a.timeoutMillis()), raw::cancel, a.timeoutMillis());
    }
    private void awaitRawProduce(AwaitRawProduce a) throws Exception {
        var tracked = Objects.requireNonNull(operations.get(a.start().id()), "no outstanding raw Produce at " + a.start().id());
        var start = Objects.requireNonNull(rawStarts.get(a.start().id()), "no raw Produce started at " + a.start().id());
        require(tracked.managed().owner().equals(a.actor()) && start.action.actor().equals(a.actor()) && start.outcome == null, "await names another actor or repeats");
        start.outcome = (RawProducer.Outcome) tracked.op().await(tracked.timeoutMillis() + 5_000L);
        operations.release(a.start().id());
    }
    /** Completes the receipt: the disconnect count now must agree with the branch the request took. */
    private void checkRawConnection(CheckRawConnection a) {
        var start = Objects.requireNonNull(rawStarts.remove(a.start().id()), "no raw Produce started at " + a.start().id());
        require(start.action.actor().equals(a.actor()) && start.outcome != null, "the raw Produce was not awaited, or names another actor");
        var outcome = start.outcome;
        rawReceipts.add(new OutstandingRequestReport.Raw(a.actor(), a.start().id(), outcome.responseError(), outcome.peerClosed(),
                outcome.disconnectsBefore(), outcome.disconnectsObserved(), raw(a.actor()).disconnects(), outcome.elapsedMillis()));
    }
    private void awaitMemberRequest(AwaitMemberRequest a) throws Exception {
        var tracked = Objects.requireNonNull(operations.get(a.start().id()), "no outstanding member request at " + a.start().id());
        require(tracked.managed().owner().equals(a.actor()), "await names another actor");
        var receipt = (OutstandingRequestReport.Member) tracked.op().await(tracked.timeoutMillis() + 5_000L);
        operations.release(a.start().id());
        memberReceipts.add(receipt);
    }
    private GroupWire groupWire(String id) { return Objects.requireNonNull(groupWires.get(id), "classic group actor not open: " + id); }
    private void groupExchange(ActionId ordinal, GroupExchange a) throws Exception {
        var member = groupWire(a.actor());
        int t = a.timeoutMillis();
        long[] fetched = null;
        int error = switch (a.operation()) {
            case DISCOVER -> member.discover(t);
            case JOIN -> member.join(false, t);
            case JOIN_PHASE_ONE -> member.join(true, t);
            case JOIN_STABLE -> member.joinStable(t);
            case SYNC_OR_REJOIN -> member.syncOrRejoin(t);
            case SYNC -> member.sync(t);
            case HEARTBEAT -> member.heartbeat(t);
            case LEAVE -> member.leave(t);
            case COMMIT -> member.commit(a.offset().orElseThrow(), a.memberless(), t);
            case FETCH -> { fetched = member.fetch(t); yield (int) fetched[0]; }
            default -> throw new IllegalArgumentException("unsupported group operation " + a.operation());
        };
        wireResponse(ordinal, a, ActorWireReport.Kind.GROUP, fetched != null && fetched[1] >= 0 ? OptionalLong.of(fetched[1]) : OptionalLong.empty(), error);
    }
    private TransactionWire txnWire(String id) { return Objects.requireNonNull(txnWires.get(id), "classic transaction actor not open: " + id); }
    private void transactionExchange(ActionId ordinal, TransactionExchange a) throws Exception {
        var wire = txnWire(a.actor());
        int t = a.timeoutMillis();
        int error;
        try {
            error = switch (a.operation()) {
                case DISCOVER -> wire.discover(t);
                case INIT -> wire.init(a.version().orElse(3), a.transactionTimeoutMillis().orElse(60_000), t);
                case ENROL -> wire.enrol(t);
                case PRODUCE -> wire.produce(a.value(), t);
                case END -> wire.end(a.commit().orElseThrow(), a.epochDelta(), a.version().orElse(3), t);
            };
        } catch (java.io.IOException failed) {
            throw new IllegalStateException("exact " + a.operation() + " transport failure: " + failed, failed);
        }
        var identity = a.operation() == TransactionOperation.INIT && error == 0 ? wire.issued() : Optional.<ActorWireReport.Response.Identity>empty();
        wireResponse(ordinal, a, ActorWireReport.Kind.TRANSACTION, OptionalLong.empty(), identity, error);
    }
    private void commitConsumed(ActionId ordinal, CommitConsumed a) throws Exception {
        member(a.actor()).commit(a.timeoutMillis());
        admitPoll(ordinal, a, new NativeConsumerReport.Commit(a.actor(), ordinal));
    }
    private void checkConsumerErrors(ActionId ordinal, CheckConsumerErrors a) throws Exception {
        var m = member(a.actor());
        if (a.untilError().isPresent()) {
            // The stop condition of the observation, not an expectation: a consumer error that never comes is reported as the absence it is, and judged by the definition.
            m.awaitOrDeadline(() -> m.faultsSoFar().stream().anyMatch(f -> f.code().isPresent() && f.code().getAsInt() == a.untilError().getAsInt()
                    && (!a.untilNonRetriable() || !f.retriable().orElse(true))), a.timeoutMillis());
        }
        var faults = m.faultsSoFar();
        var observed = faults.stream().map(f -> new NativeConsumerReport.Error(f.message(), f.code(), f.retriable())).toList();
        var receipt = new NativeConsumerReport.Errors(a.actor(), ordinal, observed);
        NativeConsumerAdmission.validate(Map.of(ordinal, a), Optional.of(new NativeConsumerReport(List.of(receipt))));
        polls.add(receipt);
    }
    /** Real group and transaction routing on the actor's own connection: one FindCoordinator per key, each answered without error. */
    private void establishRouting(ActionId ordinal, EstablishRouting a) throws Exception {
        var wire = wire(a.actor());
        var answers = new int[2];
        int lookup = 0;
        for (var key : List.of(Map.entry(org.apache.kafka.common.requests.FindCoordinatorRequest.CoordinatorType.GROUP, a.group()),
                Map.entry(org.apache.kafka.common.requests.FindCoordinatorRequest.CoordinatorType.TRANSACTION, a.transactionalId()))) {
            var data = new org.apache.kafka.common.message.FindCoordinatorRequestData().setKeyType(key.getKey().id()).setKey(key.getValue());
            var response = wire.call(org.apache.kafka.common.requests.FindCoordinatorResponse.class, org.apache.kafka.common.protocol.ApiKeys.FIND_COORDINATOR,
                    (short) 3, new org.apache.kafka.common.requests.FindCoordinatorRequest.Builder(data), "kestrel-wire", a.timeoutMillis());
            answers[lookup++] = response.data().errorCode();
        }
        wireResponse(ordinal, a, ActorWireReport.Kind.ROUTING, OptionalLong.empty(), answers);
    }
    /** An exact non-transactional InitProducerId at the stated version; the identity it returns is the observation. */
    private void wireInitProducerId(ActionId ordinal, WireInitProducerId a) throws Exception {
        var data = new org.apache.kafka.common.message.InitProducerIdRequestData().setTransactionalId(null)
                .setTransactionTimeoutMs(Integer.MAX_VALUE).setProducerId(-1).setProducerEpoch((short) -1);
        var response = wire(a.actor()).call(org.apache.kafka.common.requests.InitProducerIdResponse.class, org.apache.kafka.common.protocol.ApiKeys.INIT_PRODUCER_ID,
                (short) a.version(), new org.apache.kafka.common.requests.InitProducerIdRequest.Builder(data), "kestrel-wire", a.timeoutMillis());
        require(response.data().errorCode() == 0, "exact InitProducerId answered error " + response.data().errorCode());
        var receipt = new ProtocolExchangeReport.InitIdentity(a.actor(), ordinal, response.data().producerId(), response.data().producerEpoch(), a.version());
        ProtocolExchangeAdmission.validate(Map.of(ordinal, a), Optional.of(new ProtocolExchangeReport(List.of(receipt))));
        exchanges.add(receipt);
    }
    /** One exact Produce request carrying every declared topic-partition entity; each entity's own error is the observation. */
    private void wireBatchProduce(ActionId ordinal, WireBatchProduce a) throws Exception {
        var errors = WireOperations.batchProduce(wire(a.actor()), a);
        ActorReportContract.validateBatchProduce(a.actor(), a.entities(), new BatchProduceReport.Receipt(a.actor(), ordinal, errors));
        batches.add(new BatchProduceReport.Receipt(a.actor(), ordinal, errors));
    }
    /**
     * Exact Produce under an acknowledgment policy. ACKED reads the answer; SEND_ONLY (acks=0) writes and reads nothing; UNAVAILABLE and
     * RECOVERED use a new socket to the retained peer, where a refused connection or closed socket is the transport outcome and not a
     * Kafka result. The receipt is the client socket observation, never evidence of a durable append.
     */
    private void wireAcksProduce(ActionId ordinal, WireAcksProduce a) throws Exception {
        var current = wire(a.actor());
        boolean fresh = a.freshConnection();
        WireConnection socket = current;
        boolean sent = false;
        java.util.OptionalInt error = java.util.OptionalInt.empty();
        String transport = "";
        try {
            if (fresh) socket = WireConnection.open(current.address(), a.timeoutMillis());
            sent = true;
            error = WireOperations.produceWithAcks(socket, addressed(a.topic()), a.partition(), a.version(), a.acks(), a.value(), a.timeoutMillis());
        } catch (java.io.IOException failure) {
            // a refused or failed connection is what the receipt reports (whether the experiment required it is the definition's statement)
            transport = failure.getClass().getSimpleName() + ": " + failure.getMessage();
        } finally {
            if (fresh && socket != null && socket != current) socket.close();
        }
        var receipt = new WireAcksReport.Receipt(a.actor(), ordinal, sent, error, transport);
        ActorReportContract.validateAcks(a.actor(), receipt);
        acknowledgments.add(receipt);
    }
    private void openDirect(OpenDirectConsumer d) {
        var actor = Objects.requireNonNull(declarations.get(d.actor()));
        require(actor.role() == Role.DIRECT_CONSUMER && !readers.containsKey(d.actor()) && !closed.contains(d.actor()), "invalid direct Open");
        var client = consumer(d.actor(), ReadIsolation.READ_UNCOMMITTED, d.reset(), d.maxPartitionBytes(), d.metadataMaxAgeMillis());
        // Register ownership before any operation that can throw.
        readers.put(d.actor(), client);
        client.assign(d.partitions().stream().map(p -> tp(plan.topic(),p.partition())).toList());
        for (var p : d.partitions()) {
            var entity = tp(plan.topic(), p.partition());
            if (p.offset() == -2) client.seekToBeginning(List.of(entity));
            else if (p.offset() == -1) client.seekToEnd(List.of(entity));
            else client.seek(entity, p.offset());
        }
    }
    /**
     * A native consumer that names a group but is assigned the topic's partitions directly: it resumes from the group's committed
     * offsets, resets by the declared policy when that position is out of range, and commits without ever joining the group.
     */
    private void openGroupConsumer(OpenGroupConsumer a) {
        var actor = Objects.requireNonNull(declarations.get(a.actor()));
        require(actor.role() == Role.MANUAL_GROUP_CONSUMER && !readers.containsKey(a.actor()) && !closed.contains(a.actor()), "invalid group consumer Open");
        var client = consumer(a.actor(), ReadIsolation.READ_UNCOMMITTED, a.reset(), 0, a.metadataMaxAgeMillis(), actor.group());
        // Register ownership before any operation that can throw.
        readers.put(a.actor(), client);
        var partitions = Objects.requireNonNull(client.partitionsFor(plan.topic()), "no partitions for " + plan.topic());
        require(!partitions.isEmpty(), "Metadata returned no partitions for " + plan.topic());
        client.assign(partitions.stream().map(info -> tp(plan.topic(), info.partition())).toList());
    }
    /** Commit the position after a record this actor was actually handed: the offset names the consumed record, the group stores the next. */
    private void commitRecord(ActionId ordinal, CommitRecord a) {
        boolean consumed = polls.stream().anyMatch(r -> r instanceof NativeConsumerReport.Poll poll && poll.actor().equals(a.actor())
                && poll.records().stream().anyMatch(x -> x.partition() == a.partition() && x.offset() == a.offset()));
        require(consumed, "the record at offset " + a.offset() + " was never consumed by " + a.actor());
        reader(a.actor()).commitSync(Map.of(tp(plan.topic(), a.partition()), new OffsetAndMetadata(a.offset() + 1)), Duration.ofMillis(a.timeoutMillis()));
        polls.add(new NativeConsumerReport.SelectedCommit(a.actor(), ordinal, a.partition(), a.offset()));
    }
    private static TopicPartition tp(String topic,int partition) { return new TopicPartition(topic,partition); }

    /**
     * What became of one record, as the client saw it: acknowledged (at the offset the broker named, or none when it names none), or failed with the
     * error the client saw. A failed send is an honest observation and is reported, exactly as a consumer's binding reports it; the definition says
     * whether the experiment required the acknowledgement. An interruption, or an acknowledgement that is for another record, is not an outcome of the
     * send and stays a failure of the executor.
     */
    private ClientOperationReport.Ack acknowledgement(Writer writer, String topic, ActorWorkload.Record record, Deadline deadline) throws Exception {
        try {
            var meta = send(writer, topic, record, deadline);
            return new ClientOperationReport.Ack(meta.topic(), meta.partition(), meta.offset(), record.key(), record.value(), "");
        } catch (ExecutionException failure) {
            if (!(failure.getCause() instanceof KafkaException nativeError) || nativeError instanceof InterruptException) throw failure;
            return failed(topic, record, nativeError);
        } catch (TimeoutException expired) {
            return failed(topic, record, expired);
        } catch (KafkaException nativeError) {
            if (nativeError instanceof InterruptException) throw nativeError;
            return failed(topic, record, nativeError);
        }
    }
    private ClientOperationReport.Ack failed(String topic, ActorWorkload.Record record, Exception error) {
        return new ClientOperationReport.Ack(topic, fixed(record), -1, record.key(), record.value(), String.valueOf(error));
    }

    private RecordMetadata send(Writer writer, String topic, ActorWorkload.Record record, Deadline deadline) throws Exception {
        deadline.remaining();
        var future = writer.producer.send(new ProducerRecord<>(topic, fixed(record), bytes(record.key()), bytes(record.value())));
        var meta = future.get(deadline.remaining().toNanos(), TimeUnit.NANOSECONDS);
        require(topic.equals(meta.topic()) && fixed(record) == meta.partition(), "native acknowledgment entity differs");
        return meta;
    }
    /**
     * An attempt that must end in success within its retry bound: the application resends the same record after a native
     * refusal, paced by a short backoff, until it is acknowledged or the bound expires. Only the final success is reported;
     * what the earlier attempts did on the wire is for the independent trace to show.
     */
    private void retriedAttempt(ActionId ordinal, ProduceAttempt a, String topic) throws Exception {
        var bound = new Deadline(a.retryMillis());
        while (true) {
            try {
                send(writer(a.actor()), topic, a.record(), new Deadline(Math.min(a.timeoutMillis(), (int) Math.max(1, bound.left() / 1_000_000))));
                break;
            } catch (ExecutionException failure) {
                if (!(failure.getCause() instanceof KafkaException nativeError) || nativeError instanceof InterruptException) throw failure;
            } catch (KafkaException nativeError) {
                if (nativeError instanceof InterruptException) throw nativeError;
            }
            bound.remaining(); // the retry bound, not a Kafka result, ends the attempt
            TimeUnit.MILLISECONDS.sleep(200); // pacing between resends, not synchronization
        }
        var receipt = new ProducerOutcomeReport.Attempt(a.actor(), ordinal, topic, fixed(a.record()), true, "", OptionalInt.empty(), false);
        ProducerOutcomeAdmission.validate(plan.topic(), Map.of(ordinal, a), Optional.of(new ProducerOutcomeReport(List.of(receipt))), List.of());
        outcomes.add(receipt);
    }
    private void attempt(ActionId ordinal, ProduceAttempt a) throws Exception {
        var deadline = new Deadline(a.timeoutMillis());
        String topic = a.topic().isEmpty() ? plan.topic() : a.topic();
        String error = "";
        OptionalInt code = OptionalInt.empty();
        if (a.retryMillis() != 0) { retriedAttempt(ordinal, a, topic); return; }
        try { send(writer(a.actor()), topic, a.record(), deadline); }
        catch (ExecutionException failure) {
            if (!(failure.getCause() instanceof KafkaException nativeError) || localOutcome(nativeError)) throw failure;
            deadline.remaining(); // a late or caller-side timeout is not a native outcome
            error = nativeError.getClass().getName();
            code = kafkaCode(nativeError);
        } catch (KafkaException nativeError) {
            if (localOutcome(nativeError)) throw nativeError;
            deadline.remaining();
            error = nativeError.getClass().getName();
            code = kafkaCode(nativeError);
        }
        // The code is the client's own mapping of the exception it surfaced: a client claim. Whether that error arrived
        // on the wire in this attempt, or from the client's retained state, is decided by the independent trace.
        var receipt = new ProducerOutcomeReport.Attempt(a.actor(),ordinal,topic,fixed(a.record()),error.isEmpty(),error,code,false);
        ProducerOutcomeAdmission.validate(plan.topic(),Map.of(ordinal,a),Optional.of(new ProducerOutcomeReport(List.of(receipt))),List.of());
        outcomes.add(receipt);
    }

    /** The Kafka error the client reports for an exception it surfaced; empty when it has no protocol error. */
    private static OptionalInt kafkaCode(Throwable failure) {
        // Not every client exception is an ApiException (OffsetOutOfRangeException is not), but the client maps each to a Kafka error.
        // The consumer raises its own OffsetOutOfRangeException (not in the Errors registry) exactly for OFFSET_OUT_OF_RANGE.
        if (failure instanceof org.apache.kafka.clients.consumer.OffsetOutOfRangeException) return OptionalInt.of(Errors.OFFSET_OUT_OF_RANGE.code());
        var errors = Errors.forException(failure);
        return errors == Errors.UNKNOWN_SERVER_ERROR || errors == Errors.NONE ? OptionalInt.empty() : OptionalInt.of(errors.code());
    }
    private static boolean localOutcome(Throwable failure) {
        return failure instanceof InterruptException || failure instanceof org.apache.kafka.common.errors.TimeoutException;
    }

    /** The producer's first exchange for this topic: partitionsFor on a client that has never fetched it sends Metadata. */
    private void metadata(Metadata a) {
        var w = writer(a.actor());
        require(!w.identified && !w.inTransaction && w.pending == 0 && !w.used, "Metadata is only the first exchange of a fresh producer");
        var partitions = w.producer.partitionsFor(plan.topic());
        require(partitions != null && !partitions.isEmpty(), "Metadata returned no partitions for " + plan.topic());
        w.used = true;
    }
    /** The group consumer of a consume-transform-produce session: one record per poll, read_committed, from the group's own start. */
    private GroupInput groupInput(Actor actor) {
        var config = common(actor.id() + "-input");
        config.put("group.id", actor.group());
        config.put("enable.auto.commit", false);
        config.put("allow.auto.create.topics", false);
        config.put("isolation.level", "read_committed");
        config.put("auto.offset.reset", "earliest");
        config.put("max.poll.records", 1);
        var consumer = new KafkaConsumer<byte[],byte[]>(config, new ByteArrayDeserializer(), new ByteArrayDeserializer());
        try { consumer.subscribe(List.of(actor.inputTopic())); }
        catch (RuntimeException failure) { closeConsumer(consumer, Duration.ZERO); throw failure; }
        return new GroupInput(consumer);
    }
    /** An independent native producer places one input record where the plan says; its acknowledgement is the only claim. */
    private void seedRecord(ActionId ordinal, SeedRecord a) throws Exception {
        var config = common("seed-" + a.topic());
        config.put("acks", "all");
        config.put("max.block.ms", a.timeoutMillis());
        try (var seed = new KafkaProducer<byte[],byte[]>(config, new ByteArraySerializer(), new ByteArraySerializer())) {
            ClientOperationReport.Ack ack;
            try {
                var metadata = seed.send(new ProducerRecord<>(a.topic(), a.partition(), null, bytes(a.value()))).get(a.timeoutMillis(), TimeUnit.MILLISECONDS);
                require(metadata.partition() == a.partition() && metadata.offset() >= 0, "the seed was acknowledged at another position");
                ack = new ClientOperationReport.Ack(a.topic(), metadata.partition(), metadata.offset(), null, a.value(), "");
            } catch (ExecutionException failure) {
                if (!(failure.getCause() instanceof KafkaException nativeError) || nativeError instanceof InterruptException) throw failure;
                ack = new ClientOperationReport.Ack(a.topic(), a.partition(), -1, null, a.value(), String.valueOf(nativeError));
            } catch (TimeoutException expired) {
                ack = new ClientOperationReport.Ack(a.topic(), a.partition(), -1, null, a.value(), String.valueOf(expired));
            }
            sends.add(new ClientOperationReport.Seeded(ordinal, ack));
        }
    }
    /** Consume the declared input and send its declared result inside the open transaction; the offset is staged at the end. */
    private void processOne(ActionId ordinal, ProcessOne a) throws Exception {
        var w = identifiedWriter(a.actor());
        require(w.input != null && w.inTransaction && w.drained() && !w.input.holdsRecord(), "ProcessOne needs an open group transaction that has consumed nothing");
        var deadline = new Deadline(a.timeoutMillis());
        var record = w.input.consume(deadline);
        var metadata = w.producer.send(new ProducerRecord<>(plan.topic(), 0, null, bytes(a.output()))).get(deadline.remaining().toMillis(), TimeUnit.MILLISECONDS);
        w.used = true;
        controls.add(new ControlLaneReport.Processed(ordinal, a.actor(), record.topic(), record.partition(), record.offset(), record.value() == null ? null : new String(record.value(), StandardCharsets.UTF_8),
                metadata.topic(), metadata.partition(), metadata.offset(), a.output()));
    }
    private void begin(ActionId ordinal, BeginTransaction a) {
        var w = writer(a.actor());
        require(w.transactional && !w.inTransaction && w.pending == 0, "BeginTransaction needs an idle transactional producer");
        if (!w.identified && deferredBegins.contains(ordinal)) { startIdentity(ordinal, a.actor(), w); return; }
        try {
            if (!w.identified) { w.producer.initTransactions(); w.identified = true; }
            w.producer.beginTransaction();
        } catch (KafkaException refusal) {
            // what the client saw is the observation; the definition says whether a refused begin satisfies the experiment
            if (localOutcome(refusal)) throw refusal;
            sends.add(new ClientOperationReport.Began(ordinal, a.actor(), Optional.empty(), String.valueOf(refusal)));
            return;
        }
        w.inTransaction = true;
        w.used = true;
        sends.add(new ClientOperationReport.Began(ordinal, a.actor(), heldIdentity(w), ""));
    }
    /**
     * The producer identity the native client itself holds, as the client's claim ({@link ProducerIdentityProbe}). It is reported only when the
     * client can be read: a runtime whose client internals differ from the series the probe is bound to, or a client that has not initialized,
     * reports none, which is never a made-up identity.
     */
    private static Optional<ClientOperationReport.Identity> heldIdentity(Writer w) {
        try {
            var identity = ProducerIdentityProbe.read(w.producer);
            if (identity.producerId() < 0 || identity.epoch() < 0) return Optional.empty();
            return Optional.of(new ClientOperationReport.Identity(identity.producerId(), identity.epoch()));
        } catch (IllegalStateException unreadable) {
            return Optional.empty();
        }
    }
    /** Initialize and begin on an owned operation, so the actor returns while the identity exchange may still be outstanding. */
    private void startIdentity(ActionId ordinal, String actor, Writer w) {
        w.deferral.begin();
        w.initBudget = new Deadline(submissionBound(actor));
        w.initPending = true;
        w.initOrdinal = ordinal;
        operations.launch(ordinal, actor, "kestrel-native-init-" + actor, () -> {
            // sent because the identity exists, not because a later action asks; every step is held to the one budget
            establishAndFlush(new IdentitySteps() {
                @Override public void initTransactions() { w.producer.initTransactions(); }
                @Override public void beginTransaction() { w.producer.beginTransaction(); w.identityEstablished = true; }
            }, w.deferral, w.initBudget, record -> w.dispatch(plan.topic(), record));
            return null;
        }, () -> { /* cancellation interrupts the thread; the client's own wait is interruptible */ }, submissionBound(actor));
    }
    /**
     * The failed acknowledgement of each record the deferred work left unsent, in order. When the identity was established the first record is the one whose dispatch
     * threw (its error is the exception) and every later one was never attempted; when initTransactions or beginTransaction failed none was ever attempted. A record
     * that was never attempted says so, so that it is not mistaken for one the client tried and refused.
     */
    static List<String> unsentErrors(boolean identityEstablished, int unsent, Throwable cause) {
        var errors = new ArrayList<String>();
        for (int i = 0; i < unsent; i++) errors.add((identityEstablished && i == 0 ? "" : "not-attempted: ") + cause.getClass().getName());
        return errors;
    }
    /** The two client calls that establish a native transactional identity. */
    interface IdentitySteps {
        void initTransactions() throws Exception;
        void beginTransaction() throws Exception;
    }
    /**
     * Establish the identity and send the work queued beside it, holding every step to {@code budget}: it is checked before the identity
     * exchange, between each step, before each send and after each send (the last one included), so a spent budget stops the work rather
     * than letting it run on. A client call that is already blocked is bounded by its own {@code max.block.ms} and by the owner's
     * watchdog, which interrupts it at the budget plus its grace; a call or a send that returns after the budget is spent is a failure,
     * never accepted late.
     */
    static <T> void establishAndFlush(IdentitySteps steps, DeferredQueue<T> deferral, Deadline budget, DeferredQueue.Sender<T> send) throws Exception {
        budget.remaining();
        steps.initTransactions();
        budget.remaining();
        steps.beginTransaction();
        budget.remaining();
        deferral.flush(item -> { budget.remaining(); send.send(item); budget.remaining(); });
    }
    /** The writer, once any outstanding identity has been established and the work queued beside it has been sent. */
    private Writer identifiedWriter(String id) throws Exception {
        var w = writer(id);
        if (w.initPending) {
            var tracked = Objects.requireNonNull(operations.get(w.initOrdinal), "no outstanding initialization at " + w.initOrdinal);
            // The initialization and the sending of the work queued beside it share one budget counted from when it began; what is left of
            // it, not a fresh one, bounds this wait, and the grace is only for the worker thread to be joined.
            try {
                tracked.op().await(TimeUnit.NANOSECONDS.toMillis(w.initBudget.left()) + 5_000L);
            } catch (KafkaException refusal) {
                // The cluster refused the initialization (or the begin that follows it). What the client saw is the observation, typed evidence that the definition judges,
                // never an infrastructure failure of the executor; only a local timeout or interruption is the executor's own.
                if (localOutcome(refusal)) throw refusal;
                operations.release(w.initOrdinal);
                w.initPending = false;
                // Three outcomes stay apart. (1) initTransactions or beginTransaction failed: the Began receipt is the failure and nothing queued was submitted. (2) Both succeeded and
                // dispatching the queued work failed: the transaction began, so Began is the success it was, the record whose dispatch threw failed, and (3) every record after it was
                // never attempted. The flush keeps the failed record and the rest held, in order, so none is lost.
                var unsent = w.deferral.abandon();
                if (w.identityEstablished) {
                    w.identified = true;
                    w.inTransaction = true;
                    w.used = true;
                    sends.add(new ClientOperationReport.Began(w.initOrdinal, id, heldIdentity(w), ""));
                    w.awaitCallbacks(w.submittedCount() - unsent.size(), 30_000);
                    var errors = unsentErrors(true, unsent.size(), refusal);
                    for (int i = 0; i < unsent.size(); i++) w.refuse(unsent.get(i), errors.get(i));
                } else {
                    w.failed = true;
                    var errors = unsentErrors(false, unsent.size(), refusal);
                    for (int i = 0; i < unsent.size(); i++) w.refuse(unsent.get(i), errors.get(i));
                    sends.add(new ClientOperationReport.Began(w.initOrdinal, id, Optional.empty(), String.valueOf(refusal)));
                }
                return w;
            }
            operations.release(w.initOrdinal);
            w.initPending = false;
            w.identified = true;
            w.inTransaction = true;
            w.used = true;
            // the transition the deferred BeginTransaction made is only now complete: report it, with the identity the client holds
            sends.add(new ClientOperationReport.Began(w.initOrdinal, id, heldIdentity(w), ""));
        }
        return w;
    }
    /** One native end. A reported retriable error is retried until the separate retry bound; nothing else is. */
    private void end(ActionId ordinal, EndTransaction a) throws Exception {
        var w = identifiedWriter(a.actor());
        require(w.transactional && (w.inTransaction || w.failed && !a.commit()) && w.drained(),
                "EndTransaction needs an active transaction with no outstanding callbacks");
        var attempts = new Deadline(Math.max(a.timeoutMillis(), a.retryMillis()));
        String error = "";
        while (true) {
            try {
                if (a.commit()) { if (w.input != null) w.input.stage(w.producer); w.producer.commitTransaction(); } else w.producer.abortTransaction();
                break;
            } catch (RetriableException failure) {
                if (a.retryMillis() == 0) { error = String.valueOf(failure); break; }
                try { attempts.remaining(); }
                catch (TimeoutException spent) { error = String.valueOf(failure); break; } // the application's own retry bound is spent: the last error the client saw
            } catch (KafkaException refusal) {
                // the end did not complete: what the client saw is the observation, not an executor failure
                if (localOutcome(refusal)) throw refusal;
                error = String.valueOf(refusal);
                break;
            }
        }
        if (!error.isEmpty()) {
            w.inTransaction = false; // unresolved until an explicit abort or abandonment
            w.failed = true;
            sends.add(new ClientOperationReport.Ended(ordinal, a.actor(), a.commit(), Optional.empty(), error));
            return;
        }
        w.inTransaction = false;
        w.failed = false;
        if (w.input != null) w.input.ended(a.commit());
        sends.add(new ClientOperationReport.Ended(ordinal, a.actor(), a.commit(), heldIdentity(w), ""));
    }
    /**
     * Attempt the commit and report what became of it: a refusal the client returned before its deadline (a local timeout is neither a refusal nor
     * a success, and ends the run), or a success. Whether the experiment required the refusal is the definition's judgment, never this executor's.
     * The producer is left to be abandoned (or its transaction aborted) by the plan, whichever way the attempt ended.
     */
    private void commitAttempt(ActionId ordinal, CommitAttempt a) throws Exception {
        var w = identifiedWriter(a.actor());
        require(w.transactional && w.inTransaction && w.drained(), "CommitAttempt needs an active transaction with no outstanding callbacks");
        var deadline = new Deadline(a.timeoutMillis());
        ProducerOutcomeReport.CommitAttempt receipt;
        try {
            w.producer.commitTransaction();
            receipt = new ProducerOutcomeReport.CommitAttempt(a.actor(), ordinal, "", OptionalInt.empty(), true);
        } catch (KafkaException refusal) {
            require(!localOutcome(refusal), "commit did not return before its deadline: " + refusal.getClass().getName());
            deadline.remaining();
            receipt = new ProducerOutcomeReport.CommitAttempt(a.actor(), ordinal, refusal.getClass().getName(), kafkaCode(refusal), true);
        }
        w.inTransaction = false; // unresolved by the plan until an explicit abort or abandonment
        w.failed = true;
        ProducerOutcomeAdmission.validate(plan.topic(), Map.of(ordinal, a), Optional.of(new ProducerOutcomeReport(List.of(receipt))), List.of());
        outcomes.add(receipt);
    }
    /** Dispose of the producer. An optional abort is an attempt only; it is never reported as an outcome. */
    private void abandon(ActionId ordinal, AbandonTransaction a) throws Exception {
        var w = identifiedWriter(a.actor());
        require(w.transactional && (w.inTransaction || w.failed), "AbandonTransaction needs an active or failed transaction");
        String abortError = "";
        if (a.attemptAbort()) {
            // an attempt: the error the client saw is observed here, and the independent evidence decides what became of the transaction
            try { w.producer.abortTransaction(); } catch (KafkaException refused) { abortError = String.valueOf(refused); }
        }
        closeProducer(w.producer, Duration.ZERO);
        writers.remove(a.actor());
        require(closed.add(a.actor()), "actor closed twice");
        sends.add(new ClientOperationReport.Abandoned(ordinal, a.actor(), a.attemptAbort(), abortError));
    }

    /**
     * Poll until {@code done} or until the deadline: a poll whose stop condition the deadline reached first returns what it saw, because what the
     * consumer received (and any error it raised) is the observation the definition's statement of the poll judges, and ending the session instead would
     * leave the run with no receipt for a poll that did run. When errors are tolerated, a native refusal raised by the client is recorded with the Kafka error it
     * maps to and polling continues; a local timeout or interruption never is one. An error without a mapped code is recorded
     * without it, which the shared receipt admission then refuses wherever a code is required.
     */
    static List<NativeConsumerReport.Record> poll(org.apache.kafka.clients.consumer.Consumer<byte[],byte[]> reader, String topic, String actor, Deadline deadline,
            java.util.function.Predicate<List<NativeConsumerReport.Record>> done, boolean tolerate, List<String> errors, List<Integer> codes) throws Exception {
        var result = new ArrayList<NativeConsumerReport.Record>();
        do {
            interrupted();
            if (deadline.left() == 0) break;
            try {
                var batch = reader.poll(deadline.remaining());
                interrupted();
                for (var record : batch) {
                    require(record.topic().equals(topic), "foreign poll topic for " + actor);
                    result.add(new NativeConsumerReport.Record(record.partition(), record.offset(),text(record.value())));
                    require(result.size() <= MAX_RECORDS, "native poll receipt overflow");
                }
            } catch (KafkaException refusal) {
                if (!tolerate || localOutcome(refusal) || errors.size() >= MAX_RECORDS) throw refusal;
                errors.add(refusal.getClass().getName());
                kafkaCode(refusal).ifPresent(codes::add);
                TimeUnit.MILLISECONDS.sleep(50); // a persistent error is observed, not spun on
            }
        } while (!done.test(result));
        return List.copyOf(result);
    }
    private void pollRecords(ActionId ordinal, PollRecords a) throws Exception {
        var errors = new ArrayList<String>();
        var codes = new ArrayList<Integer>();
        // the stop condition is the request's; what the poll must have returned, and which errors it may have raised, is the definition's statement
        var records = poll(reader(a.actor()), plan.topic(), a.actor(), new Deadline(a.timeoutMillis()),
                got -> a.untilError() ? !errors.isEmpty() : got.size() >= a.records(), a.tolerateErrors(), errors, codes);
        admitPoll(ordinal,a,new NativeConsumerReport.Poll(a.actor(),ordinal,records,errors,codes));
    }
    private void pollNative(ActionId ordinal, PollNative a) throws Exception {
        var errors = new ArrayList<String>();
        var codes = new ArrayList<Integer>();
        var records = poll(reader(a.actor()),plan.topic(),a.actor(),new Deadline(a.timeoutMillis()),got -> switch (a.mode()) {
            case ONE_CALL -> true;
            case NONEMPTY -> !got.isEmpty();
            case CONTAINS_VALUE -> got.stream().anyMatch(r -> r.value().equals(a.value()));
        }, a.tolerateErrors(), errors, codes);
        admitPoll(ordinal,a,new NativeConsumerReport.Poll(a.actor(),ordinal,records,errors,codes));
    }
    private void listOffset(ActionId ordinal, NativeListOffset a) throws Exception {
        var entity = tp(plan.topic(),a.partition());
        var client = reader(a.actor()); var bound = Duration.ofMillis(a.timeoutMillis());
        var offsets = a.timestamp() == -2 ? client.beginningOffsets(List.of(entity),bound) : client.endOffsets(List.of(entity),bound);
        long offset = Objects.requireNonNull(offsets.get(entity),"missing native offset");
        admitPoll(ordinal,a,new NativeConsumerReport.ListOffset(a.actor(),ordinal,a.partition(),offset));
    }

    private void admitPoll(ActionId ordinal, Action action, NativeConsumerReport.Receipt receipt) {
        NativeConsumerAdmission.validate(Map.of(ordinal,action),Optional.of(new NativeConsumerReport(List.of(receipt))));
        polls.add(receipt);
    }

    /**
     * The read actions report what the Kafka consumer actually polled, never the expectation (#455): a prefix read polls until every
     * declared partition has yielded at least its declared count or the budget is spent, and reports every record received. Matching
     * is the engine's judgment of that report, not this session's, so a wrong or missing record is a failed read and not an executor fault.
     */
    private void readback(ActionId ordinal, Readback a) throws Exception {
        var seen = readPrefix(Map.of(plan.topic(), a.extent()), a.isolation(), new Deadline(30_000));
        actorReads.add(new ActorReadReport.Read(ordinal, ActorReadReport.Kind.READBACK, a.isolation(), 0, seen));
    }
    /** A fresh native subscriber reads the declared per-partition prefix of every declared topic, in the declared isolation. */
    private void readTopics(ActionId ordinal, ReadTopics a) throws Exception {
        var deadline = new Deadline(a.timeoutMillis()); // one budget for the action, however many topics it reads
        var seen = new ArrayList<ActorReadReport.ObservedRecord>();
        for (var topic : a.topics()) seen.addAll(readPrefix(Map.of(topic.topic(), topic.extent()), a.isolation(), deadline));
        actorReads.add(new ActorReadReport.Read(ordinal, ActorReadReport.Kind.READ_TOPICS, a.isolation(), 0, seen));
    }
    private List<ActorReadReport.ObservedRecord> readPrefix(Map<String,List<ReadExtent>> declared,
            ReadIsolation isolation, Deadline deadline) throws Exception {
        var wanted = new LinkedHashMap<TopicPartition,Integer>();
        for (var topic : declared.entrySet()) for (var extent : topic.getValue()) wanted.merge(tp(topic.getKey(),extent.partition()),extent.records(),Integer::sum);
        var got = new LinkedHashMap<TopicPartition,Integer>();
        var seen = new ArrayList<ActorReadReport.ObservedRecord>();
        var client = consumer("readback",isolation,ResetPolicy.EARLIEST,0,0);
        try {
            client.assign(wanted.keySet()); for (var p : wanted.keySet()) client.seek(p,0);
            while (wanted.entrySet().stream().anyMatch(w -> got.getOrDefault(w.getKey(),0) < w.getValue()) && deadline.left() > 0) {
                interrupted();
                for (ConsumerRecord<byte[],byte[]> record : client.poll(Duration.ofNanos(Math.max(1,deadline.left())))) {
                    require(seen.size() < MAX_RECORDS, "excessive readback records");
                    got.merge(tp(record.topic(),record.partition()),1,Integer::sum);
                    seen.add(observed(record));
                }
            }
            interrupted();
        } finally { closeConsumer(client,CLOSE); }
        return seen;
    }
    private static ActorReadReport.ObservedRecord observed(ConsumerRecord<byte[],byte[]> record) {
        return new ActorReadReport.ObservedRecord(record.topic(),record.partition(),record.offset(),
                record.key() == null ? null : text(record.key()),record.value() == null ? null : text(record.value()));
    }
    /** A window is read for its whole declared interval and reports every record it received; a plain window and NoCommittedRecords share this. */
    private void readWindow(ActionId ordinal, ActorReadReport.Kind kind, String topic, int partition, ReadIsolation isolation, int durationMillis) throws Exception {
        var entity = tp(topic,partition);
        var seen = new ArrayList<ActorReadReport.ObservedRecord>();
        long started = System.nanoTime();
        var client = consumer("read-window",isolation,ResetPolicy.EARLIEST,0,0);
        try {
            client.assign(List.of(entity)); client.seek(entity,0);
            var deadline = new Deadline(durationMillis);
            while (deadline.left() > 0) {
                interrupted();
                for (var record : client.poll(Duration.ofNanos(Math.max(1,deadline.left())))) {
                    require(seen.size() < MAX_RECORDS, "excessive window records");
                    seen.add(observed(record));
                }
            }
            interrupted();
        } finally { closeConsumer(client,CLOSE); }
        actorReads.add(new ActorReadReport.Read(ordinal,kind,isolation,TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started),seen));
    }
    private void window(ReadValuesWindow a) throws Exception {
        String topic = a.topic().isEmpty() ? plan.topic() : a.topic();
        var entity = tp(topic,a.partition());
        var got = new ArrayList<String>(); var seen = new HashSet<String>(); long started = System.nanoTime();
        var client = consumer("read-window",a.isolation(),ResetPolicy.EARLIEST,0,0);
        try {
            client.assign(List.of(entity)); client.seek(entity,0);
            var deadline = new Deadline(a.durationMillis());
            while (deadline.left() > 0) {
                interrupted();
                long remaining = deadline.left(); if (remaining == 0) break;
                for (var record : client.poll(Duration.ofNanos(remaining))) {
                    require(topic.equals(record.topic()) && a.partition() == record.partition(), "foreign read-window entity");
                    require(got.size() < MAX_RECORDS, "excessive window records");
                    got.add(text(record.value()));
                }
            }
            interrupted();
            if (!a.logWitness().isEmpty()) reads.add(new NamedLogReadReport.Read(a.logWitness(),
                    new studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition(topic,a.partition()),a.isolation(),TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started),got));
        } finally { closeConsumer(client,CLOSE); }
    }
    @Override public void execute(ActionId ordinal, Action action) throws Exception {
        interrupted();
        if (action instanceof Open a) open(a.actor());
        // Discovery at the client's own defaults: a Java producer always permits broker-side auto-creation.
        else if (action instanceof OpenDiscovery a) open(a.actor());
        else if (action instanceof OpenDirectConsumer a) openDirect(a);
        else if (action instanceof Close a) closeActor(a.actor());
        else if (action instanceof LookupCoordinator a) lookup(ordinal, a);
        else if (action instanceof WireConnect a) wireConnect(a);
        else if (action instanceof WireMetadata a) wireMetadata(ordinal, a);
        else if (action instanceof WireProduce a) wireProduce(ordinal, a);
        else if (action instanceof EstablishRouting a) establishRouting(ordinal, a);
        else if (action instanceof WireBatchProduce a) wireBatchProduce(ordinal, a);
        else if (action instanceof WireAcksProduce a) wireAcksProduce(ordinal, a);
        else if (action instanceof MemberRequest a) memberRequest(ordinal, a);
        else if (action instanceof MetadataPipeline a) metadataPipeline(ordinal, a);
        else if (action instanceof CaptureLeaderEpoch a) captureLeaderEpoch(ordinal, a);
        else if (action instanceof InitAtCoordinator a) initAtCoordinator(ordinal, a);
        else if (action instanceof BatchOffsetFetch a) batchOffsetFetch(ordinal, a);
        else if (action instanceof PartitionedOffsetCommit a) partitionedOffsets(ordinal, a.actor(), a.offsets().stream().map(o -> new studio.goodlabs.kafka.kestrel.domain.kafka.PartitionOffsetResult(o.partition(), o.offset(), 0, false)).toList(), true, a.timeoutMillis());
        else if (action instanceof PartitionedOffsetFetch a) partitionedOffsets(ordinal, a.actor(), a.partitions().stream().map(p -> new studio.goodlabs.kafka.kestrel.domain.kafka.PartitionOffsetResult(p, -1, 0, true)).toList(), false, a.timeoutMillis());
        else if (action instanceof ResolveTransaction a) resolveTransaction(ordinal, a);
        else if (action instanceof SeedRecord a) seedRecord(ordinal, a);
        else if (action instanceof OpenGroupConsumer a) openGroupConsumer(a);
        else if (action instanceof CommitRecord a) commitRecord(ordinal, a);
        else if (action instanceof OpenRawProducer a) openRawProducer(a);
        else if (action instanceof StartRawProduce a) startRawProduce(ordinal, a);
        else if (action instanceof AwaitRawProduce a) awaitRawProduce(a);
        else if (action instanceof CheckRawConnection a) checkRawConnection(a);
        else if (action instanceof ShareCoordinatorLookup a) shareCoordinatorLookup(ordinal, a);
        else if (action instanceof ProtocolProbePair a) protocolProbePair(ordinal, a);
        else if (action instanceof ProcessOne a) processOne(ordinal, a);
        else if (action instanceof ObserveProducerIdentity a) observeProducerIdentity(ordinal, a);
        else if (action instanceof StartTransactionInit a) startTransactionInit(ordinal, a);
        else if (action instanceof AwaitTransactionInit a) awaitTransactionInit(ordinal, a);
        else if (action instanceof ProbeSupersededTransaction a) probeSuperseded(ordinal, a);
        else if (action instanceof SettleTransaction a) settleTransaction(ordinal, a);
        else if (action instanceof RecoverTransaction a) recoverTransaction(ordinal, a);
        else if (action instanceof StageTransactionalOffset a) stageTransactionalOffset(ordinal, a);
        else if (action instanceof StableOffsetFetch a) stableOffsetFetch(ordinal, a);
        else if (action instanceof BindGroupCoordinator a) bindGroupCoordinator(ordinal, a);
        else if (action instanceof EpochEndOffset a) epochEndOffset(ordinal, a);
        else if (action instanceof AwaitMemberRequest a) awaitMemberRequest(a);
        else if (action instanceof WireInitProducerId a) wireInitProducerId(ordinal, a);
        else if (action instanceof WireListOffset a) wireListOffset(ordinal, a);
        else if (action instanceof WirePartitionRead a) wirePartitionRead(ordinal, a);
        else if (action instanceof CreateTopics a) createTopics(ordinal, a);
        else if (action instanceof TopicAdmin a) topicAdmin(ordinal, a);
        else if (action instanceof GroupExchange a) groupExchange(ordinal, a);
        else if (action instanceof TransactionExchange a) transactionExchange(ordinal, a);
        else if (action instanceof CommitConsumed a) commitConsumed(ordinal, a);
        else if (action instanceof CheckConsumerErrors a) checkConsumerErrors(ordinal, a);
        else if (action instanceof AwaitAssignment a) awaitAssignment(ordinal, a);
        else if (action instanceof BindPartition a) bindPartition(ordinal, a);
        else if (action instanceof AwaitValues a) awaitValues(ordinal, a);
        else if (action instanceof CheckRevocations a) checkRevocations(ordinal, a);
        else if (action instanceof Metadata a) metadata(a);
        else if (action instanceof BeginTransaction a) begin(ordinal, a);
        else if (action instanceof EndTransaction a) end(ordinal, a);
        else if (action instanceof CommitAttempt a) commitAttempt(ordinal, a);
        else if (action instanceof AbandonTransaction a) abandon(ordinal, a);
        else if (action instanceof Produce a) {
            var deadline = new Deadline(a.timeoutMillis() == 0 ? DEFAULT_SEND_MILLIS : a.timeoutMillis());
            var acks = new ArrayList<ClientOperationReport.Ack>();
            for (var r : a.records()) acks.add(acknowledgement(writer(a.actor()), addressed(a.topic()), r, deadline));
            sends.add(new ClientOperationReport.Produced(ordinal, a.actor(), acks));
        } else if (action instanceof QueueProduce a) { for (var r : a.records()) writer(a.actor()).queue(plan.topic(),r); }
        else if (action instanceof AwaitAcks a) controls.add(new ControlLaneReport.Acknowledged(ordinal,a.actor(),identifiedWriter(a.actor()).await(a.timeoutMillis())));
        else if (action instanceof NoAcks a) controls.add(writer(a.actor()).quiet(ordinal,a.actor(),a.durationMillis()));
        else if (action instanceof ProduceAttempt a) attempt(ordinal,a);
        else if (action instanceof PollRecords a) pollRecords(ordinal,a);
        else if (action instanceof PollNative a) pollNative(ordinal,a);
        else if (action instanceof NativeListOffset a) listOffset(ordinal,a);
        else if (action instanceof SetFetchPaused a) {
            var client = reader(a.actor()); var partitions = a.partitions().stream().map(p -> tp(plan.topic(),p)).toList();
            require(client.assignment().containsAll(partitions),"cannot pause or resume unassigned partitions");
            if (a.paused()) client.pause(partitions); else client.resume(partitions);
        } else if (action instanceof Readback a) readback(ordinal, a);
        else if (action instanceof ReadTopics a) readTopics(ordinal, a);
        else if (action instanceof ReadValuesWindow a && !a.logWitness().isEmpty()) window(a);
        else if (action instanceof ReadValuesWindow a) readWindow(ordinal, ActorReadReport.Kind.READ_WINDOW, a.topic().isEmpty() ? plan.topic() : a.topic(), a.partition(), a.isolation(), a.durationMillis());
        else if (action instanceof NoCommittedRecords a) readWindow(ordinal, ActorReadReport.Kind.NO_COMMITTED_RECORDS, addressed(a.topic()), a.partition(), ReadIsolation.READ_COMMITTED, a.durationMillis());
        // WaitInterval is the engine's: it waits and measures on the run's own clock and never reaches an executor (slice S16).
        else throw new IllegalArgumentException("unsupported native action " + action.getClass().getSimpleName());
        interrupted();
    }
    @Override public List<WorkloadObservations> reports() {
        require(writers.isEmpty() && readers.isEmpty() && wires.isEmpty() && admins.isEmpty() && members.isEmpty() && groupWires.isEmpty() && txnWires.isEmpty() && closed.equals(declarations.keySet()), "not all declared actors were closed");
        var result = new ArrayList<WorkloadObservations>();
        if (!sends.isEmpty()) result.add(new ClientOperationReport(sends));
        if (!controls.isEmpty()) result.add(new ControlLaneReport(controls));
        if (!outcomes.isEmpty()) result.add(new ProducerOutcomeReport(outcomes));
        if (!polls.isEmpty()) result.add(new NativeConsumerReport(polls));
        if (!reads.isEmpty()) result.add(new NamedLogReadReport(reads));
        if (!actorReads.isEmpty()) result.add(new ActorReadReport(actorReads));
        if (!wireResponses.isEmpty()) result.add(new ActorWireReport(wireResponses));
        if (!lookups.isEmpty()) result.add(new CoordinatorDiscoveryReport(lookups, inits, groupBindings));
        if (!exchanges.isEmpty()) result.add(new ProtocolExchangeReport(exchanges));
        require(operations.isEmpty(), "an outstanding operation was never awaited");
        require(rawStarts.isEmpty(), "a raw Produce was never awaited and checked");
        if (!initReceipts.isEmpty() || !probeReceipts.isEmpty()) result.add(new OverlappingInitReport(initReceipts, probeReceipts));
        if (!batchOffsets.isEmpty()) result.add(new BatchOffsetFetchReport(batchOffsets));
        if (!partitionedOffsets.isEmpty()) result.add(new PartitionedOffsetReport(partitionedOffsets));
        if (!identities.isEmpty()) result.add(new NativeProducerIdentityReport(identities));
        if (!shares.isEmpty()) result.add(new ShareCoordinatorReport(shares));
        if (!probePairs.isEmpty()) result.add(new ProtocolProbeReport(probePairs));
        if (!resolutions.isEmpty()) result.add(new TransactionResolutionReport(resolutions.values().stream().map(s -> new TransactionResolutionReport.Resolution(
                s.actor, s.ordinal, s.produced, s.produceError, s.commitAttempted, s.committed, s.commitError, s.abortAttempted, s.abortError)).toList(), recoveries));
        if (!batches.isEmpty()) result.add(new BatchProduceReport(batches));
        if (!acknowledgments.isEmpty()) result.add(new WireAcksReport(acknowledgments));
        require(pipelined.isEmpty(), "an outstanding pipelined request was never awaited");
        if (!memberReceipts.isEmpty() || !rawReceipts.isEmpty()) result.add(new OutstandingRequestReport(memberReceipts, rawReceipts));
        if (!captured.isEmpty()) result.add(new LeaderEpochReport(captured, queried));
        return List.copyOf(result);
    }
    /**
     * Cancel, unblock and join every outstanding operation an actor owns, within the cleanup budget. An operation that will not stop
     * stays registered, so ownership is never given up while it may still be running, and the failure is reported.
     */
    private void terminateOperations(String owner, long deadlineNanos) {
        var failures = operations.terminate(owner, deadlineNanos);
        require(failures.isEmpty(), String.join("; ", failures));
    }
    private void closeActor(String id) {
        terminateOperations(id, System.nanoTime() + CLOSE.toNanos());
        var txnWire = txnWires.remove(id);
        if (txnWire != null) {
            txnWire.close();
            require(closed.add(id), "actor closed twice");
            return;
        }
        var groupWire = groupWires.remove(id);
        if (groupWire != null) {
            groupWire.close();
            require(closed.add(id), "actor closed twice");
            return;
        }
        var member = members.get(id);
        if (member != null) {
            // The member stays owned until it has actually stopped and closed; a failure here leaves it for the session cleanup to retry.
            member.close(System.nanoTime() + CLOSE.toNanos());
            members.remove(id);
            require(closed.add(id), "actor closed twice");
            // The worker has stopped, so these checks cannot race an observation. They apply to every normally completed member, whether
            // or not the plan ever read its errors.
            member.verifyTerminal();
            return;
        }
        var admin = admins.remove(id);
        if (admin != null) admin.close(CLOSE);
        var wire = wires.remove(id);
        if (wire != null) {
            wire.close();
            require(closed.add(id), "actor closed twice");
            return;
        }
        if (admin != null && !writers.containsKey(id) && !readers.containsKey(id)) {
            require(closed.add(id), "actor closed twice");
            return;
        }
        var rawProducer = raws.remove(id);
        if (rawProducer != null) rawProducer.close();
        var w = writers.get(id);
        if (w != null) {
            require(w.drained(), "actor closed with outstanding callbacks");
            try { closeProducer(w.producer,CLOSE); } finally { writers.remove(id); if (w.input != null) w.input.close(); }
        } else {
            var r = reader(id); closeConsumer(r,CLOSE); readers.remove(id);
        }
        require(closed.add(id), "actor closed twice");
    }
    private static void closeProducer(KafkaProducer<byte[],byte[]> producer, Duration bound) {
        boolean interrupted = Thread.interrupted();
        try { producer.close(bound); } finally { if (interrupted) Thread.currentThread().interrupt(); }
    }
    private static void closeConsumer(KafkaConsumer<byte[],byte[]> consumer, Duration bound) {
        boolean interrupted = Thread.interrupted();
        try { consumer.close(bound); } finally { if (interrupted) Thread.currentThread().interrupt(); }
    }
    @Override public void close() {
        long start = System.nanoTime();
        RuntimeException failure = null;
        long deadline = start + CLOSE.toNanos();
        // Phase one, signal: every outstanding operation is cancelled (unblocking the sockets it waits on) and every group member is
        // asked to stop, before any resource is waited for. Phase two reaps them against the one shared deadline.
        operations.signal(null);
        members.values().forEach(GroupMember::requestStop);
        // Outstanding operations are cancelled first (which unblocks the sockets they wait on), then joined against the one shared budget.
        for (var stuck : operations.terminate(null, deadline)) {
            var unstopped = new IllegalStateException(stuck);
            if (failure == null) failure = unstopped; else failure.addSuppressed(unstopped);
        }
        // One cleanup budget for all clients, not a new multi-second budget for every actor.
        for (var w : writers.values()) {
            try { closeProducer(w.producer,Duration.ofNanos(Math.max(0,CLOSE.toNanos()-(System.nanoTime()-start)))); }
            catch (RuntimeException e) { if (failure == null) failure=e; else failure.addSuppressed(e); }
            if (w.input != null) {
                try { w.input.close(); }
                catch (RuntimeException e) { if (failure == null) failure=e; else failure.addSuppressed(e); }
            }
        }
        for (var r : readers.values()) {
            try { closeConsumer(r,Duration.ofNanos(Math.max(0,CLOSE.toNanos()-(System.nanoTime()-start)))); }
            catch (RuntimeException e) { if (failure == null) failure=e; else failure.addSuppressed(e); }
        }
        for (var admin : admins.values()) {
            try { admin.close(Duration.ofNanos(Math.max(0, CLOSE.toNanos() - (System.nanoTime() - start)))); }
            catch (RuntimeException e) { if (failure == null) failure = e; else failure.addSuppressed(e); }
        }
        admins.clear();
        // Every member is signalled before any is waited for, and one that does not stop stays owned (and the failure is reported).
        for (var e : GroupMember.closeAll(members, deadline)) { if (failure == null) failure = e; else failure.addSuppressed(e); }
        raws.values().forEach(RawProducer::close);
        raws.clear();
        groupWires.values().forEach(GroupWire::close);
        groupWires.clear();
        txnWires.values().forEach(TransactionWire::close);
        txnWires.clear();
        writers.clear(); readers.clear();
        wires.values().forEach(WireConnection::close);
        wires.clear();
        if (failure != null) throw failure;
    }
}
