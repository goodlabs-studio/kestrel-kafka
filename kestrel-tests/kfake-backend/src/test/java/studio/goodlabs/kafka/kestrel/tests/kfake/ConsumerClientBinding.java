// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.CreateTopicsOptions;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetOutOfRangeException;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.message.ListOffsetsRequestData;
import org.apache.kafka.common.message.MetadataResponseData;
import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.record.MemoryRecords;
import org.apache.kafka.common.record.SimpleRecord;
import org.apache.kafka.common.requests.ProduceRequest;
import org.apache.kafka.common.requests.ProduceResponse;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.ApiVersionsRequest;
import org.apache.kafka.common.requests.ApiVersionsResponse;
import org.apache.kafka.common.requests.ListOffsetsRequest;
import org.apache.kafka.common.requests.ListOffsetsResponse;
import org.apache.kafka.common.requests.MetadataRequest;
import org.apache.kafka.common.requests.MetadataResponse;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import studio.goodlabs.kafka.kestrel.api.OperationBinding;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ApiVersionReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ControlLaneReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.NativeConsumerReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProducerOutcomeReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolExchangeReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolProbeReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.OverlappingInitReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.TopicIdFetchReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.TransactionResolutionReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.KeyedBatchReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;

/**
 * A team's consumer application as a Java {@link OperationBinding} (#525, S21): a publisher and a consumer on the Kafka client (a directly assigned consumer that
 * resets by a policy, a member of a consumer group that commits what it consumed) and an offset-lookup tool that asks a broker for the first and last offsets of
 * a partition over plain protocol frames. It is handed the operations and the configuration of its actors and never what the experiment expects; it reports
 * what it received, exactly as received. It is the Java counterpart of the Go reference binding's consumer client ({@code consumerclient.go}); the two are held
 * to the same judgments by the equivalence fixtures.
 *
 * <p>The defects are its negative controls: a consumer that does not poll yet reports a poll (an empty one), and one that reports every offset it saw shifted
 * by one, and one that says every exact Produce was accepted although the broker answered another code, never pass. A consumer that reports nothing is the {@link UnreportingBinding} around it.
 */
final class ConsumerClientBinding implements OperationBinding {
    enum Defect { NONE, SKIPS_THE_POLL, REPORTS_SHIFTED_OFFSETS, ACCEPTS_EVERY_PRODUCE, ACCEPTS_EVERY_READ, ACCEPTS_EVERY_ADMIN_REQUEST, SKIPS_THE_ADMIN_REQUEST, ACCEPTS_EVERY_TRANSACTION_REQUEST, SKIPS_THE_TRANSACTION_REQUEST, CLAIMS_EVERY_PARTITION, HIDES_THE_REVOCATIONS, REPORTS_A_WRONG_PROBE_ANSWER, PROBES_NOTHING,
        /** The transactional client (a group client or a transactional producer) reports its resolution committed and never ends the transaction. */
        RESOLVES_NOTHING,
        /** The transactional producer reports its resolution committed and aborts the transaction instead, so that nothing it sent is committed and nothing is left open. */
        ABORTS_WHAT_IT_REPORTS_COMMITTED,
        /** The recovering transactional producer reports its fresh transaction committed and sends nothing. */
        RECOVERS_NOTHING,
        /** The transactional producer commits the transaction it was told to abort, and says so. */
        COMMITS_WHAT_IT_WAS_TOLD_TO_ABORT,
        /** The recovering session reports it consumed another value than it consumed, an empty value, or none at all. */
        REPORTS_A_WRONG_CONSUMED_VALUE, REPORTS_AN_EMPTY_CONSUMED_VALUE, OMITS_THE_CONSUMED_VALUE,
        /** The Fetch addressed by topic id reports the identity of the newest incarnation it learned of, not the one it addressed. */
        REPORTS_THE_CURRENT_TOPIC_ID,
        /** The Fetch addressed by topic id is never sent: it reports an answer that looks plausible (no error, nothing read). */
        FETCHES_NOTHING,
        /** The Fetch addressed by an identity the application found itself (v16) reports an identity that is not the one it found nor the one it sent. */
        REPORTS_A_FOREIGN_TOPIC_ID,
        /** The stable offset fetch reports the offset the transaction will commit as stable, whatever the coordinator answered while it was still pending. */
        REPORTS_A_PENDING_OFFSET_AS_STABLE,
        /** The transactional offset is never sent: the staging reports the two answers a successful one would have had. */
        STAGES_NOTHING,
        /** The native offset lookup asks the primary topic whatever topic it was told to ask, and reports the topic it was asked. */
        LISTS_THE_PRIMARY_TOPIC,
        /** The keyed Produce reports each acknowledgement at another partition than the one the broker wrote it to. */
        REPORTS_A_WRONG_KEYED_PARTITION,
        /** The keyed Produce sends nothing and reports an acknowledgement for every record it was asked to send. */
        SENDS_NO_KEYED_RECORDS,
        /** The keyed Produce sends every batch to the primary topic whatever topic it was told to send to, and reports the topic it was asked. */
        PRODUCES_TO_THE_PRIMARY_TOPIC }

    private final Defect defect;

    /** The product action the application performs at a checkpoint of an incarnation recipe: it asks the cluster which topic it now names and keeps that identity as its pointer. */
    static final String PERSIST_TOPIC_IDENTITY = "persist-topic-identity-pointer";

    /** The identity pointers the application kept, one per intervention it performed, in order: {@code checkpoint=<topic id>}. A claim of the application; a test reads it beside the cluster's own topology. */
    private final List<String> pointers = new java.util.concurrent.CopyOnWriteArrayList<>();

    ConsumerClientBinding(Defect defect) { this.defect = defect; }

    /** What the application persisted at each intervention, as {@code checkpoint=<topic id>} in the order it acted. */
    List<String> persistedPointers() { return List.copyOf(pointers); }

    @Override public ClientProfile clientProfile() { return ClientProfile.declared("consumer-client/1", Set.of()); }

    @Override public Capabilities capabilities() {
        return Capabilities.performing(ActorWorkload.Open.class, ActorWorkload.Close.class, ActorWorkload.Metadata.class, ActorWorkload.Produce.class,
                ActorWorkload.OpenDirectConsumer.class, ActorWorkload.PollRecords.class, ActorWorkload.AwaitValues.class, ActorWorkload.CommitConsumed.class,
                ActorWorkload.WireConnect.class, ActorWorkload.WireListOffset.class, ActorWorkload.WireProduce.class, ActorWorkload.ProduceAttempt.class,
                ActorWorkload.ReadValuesWindow.class, ActorWorkload.Readback.class, ActorWorkload.WirePartitionRead.class,
                ActorWorkload.CreateTopics.class, ActorWorkload.TopicAdmin.class, ActorWorkload.TransactionExchange.class,
                ActorWorkload.AwaitAssignment.class, ActorWorkload.BindPartition.class, ActorWorkload.CheckRevocations.class,
                ActorWorkload.ProbeApiVersions.class, ActorWorkload.WireThrottleProbe.class, ActorWorkload.ProtocolProbePair.class,
                // the transactional group client (S24b): a session that consumes a record of its input and commits the output and the consumed position in one transaction
                ActorWorkload.SeedRecord.class, ActorWorkload.BeginTransaction.class, ActorWorkload.ProcessOne.class, ActorWorkload.ResolveTransaction.class, ActorWorkload.RecoverTransaction.class,
                // the topic incarnation client (S24c): the exact Metadata that names the topic's identity, the Fetch addressed by that identity, the native offset lookup and the identity pointer it keeps
                ActorWorkload.WireMetadata.class, ActorWorkload.NativeListOffset.class,
                // the overlapping initialization client (S24c): an InitProducerId that stays outstanding while another connection takes the transactional id over, its join, and the probe of the
                // identity the older one was issued
                ActorWorkload.StartTransactionInit.class, ActorWorkload.AwaitTransactionInit.class, ActorWorkload.ProbeSupersededTransaction.class,
                // the transactional offset client (S24c): a classic group member that finds its coordinator, joins and syncs over its own connection, a transaction that stages an offset for the
                // group, and the stable offset fetch that waits out a pending one
                ActorWorkload.GroupExchange.class, ActorWorkload.StageTransactionalOffset.class, ActorWorkload.StableOffsetFetch.class,
                // the transactional producer client (S24d): sends inside a transaction (one at a time, or queued and awaited), ends it, resolves it with budgets, settles it and is recovered by a fresh producer;
                // ProduceAttempt, CommitAttempt and AbandonTransaction are the remaining transaction variants (#615)
                ActorWorkload.QueueProduce.class, ActorWorkload.AwaitAcks.class, ActorWorkload.EndTransaction.class, ActorWorkload.SettleTransaction.class,
                ActorWorkload.CommitAttempt.class, ActorWorkload.AbandonTransaction.class,
                // the keyed producer (S24g): a native producer that leaves the partition to the default key partitioner, sending keyed records in declared batches
                ActorWorkload.OpenKeyedProducer.class, ActorWorkload.ProduceKeyed.class).intervening(PERSIST_TOPIC_IDENTITY);
    }

    /**
     * Why the transactional operations of a plan are not performed by this application, empty when they are. They are performed for a transactional group client (a session that consumes
     * from its input topic and commits the output with the consumed position, S24b) and for a transactional producer (a native producer under a transactional id that sends inside a
     * transaction, ends, resolves, settles and is recovered by a fresh producer, S24d), each for its own actor role. Whatever the application does not do as the plan asks is refused by name
     * and never run on a substitute.
     */
    private static java.util.Optional<String> transactionProblem(studio.goodlabs.kafka.kestrel.domain.scenario.OperationRequest request) {
        var actors = new HashMap<String, ActorWorkload.Actor>();
        for (var actor : request.plan().actors()) actors.put(actor.id(), actor);
        var operations = request.plan().operations();
        for (var actor : actors.values()) {
            if (actor.role() != ActorWorkload.Role.TRANSACTIONAL_PRODUCER) continue;
            if (actor.maxInflight() != 0)
                return java.util.Optional.of("the consumer client's transactional producer states no limit of requests in flight (actor " + actor.id() + " declares " + actor.maxInflight() + ")");
        }
        for (int i = 0; i < operations.size(); i++) {
            var operation = operations.get(i);
            if (operation instanceof ActorWorkload.ObserveProducerIdentity o)
                return java.util.Optional.of("the consumer client does not observe producer identity: the public Kafka clients expose neither producer id nor epoch (actor " + o.actor() + ")");
            String actor = operation instanceof ActorWorkload.BeginTransaction b ? b.actor() : operation instanceof ActorWorkload.ProcessOne p ? p.actor()
                    : operation instanceof ActorWorkload.ResolveTransaction r ? r.actor() : operation instanceof ActorWorkload.RecoverTransaction r ? r.actor()
                    : operation instanceof ActorWorkload.EndTransaction e ? e.actor() : operation instanceof ActorWorkload.SettleTransaction s ? s.actor()
                    : operation instanceof ActorWorkload.QueueProduce q ? q.actor() : operation instanceof ActorWorkload.AwaitAcks a ? a.actor()
                    : operation instanceof ActorWorkload.ProduceAttempt pa ? pa.actor() : operation instanceof ActorWorkload.CommitAttempt ca ? ca.actor()
                    : operation instanceof ActorWorkload.AbandonTransaction ab ? ab.actor() : null;
            if (operation instanceof ActorWorkload.Metadata m && actors.get(m.actor()) != null
                    && (actors.get(m.actor()).role() == ActorWorkload.Role.TRANSACTIONAL_PRODUCER || actors.get(m.actor()).role() == ActorWorkload.Role.GROUP_TRANSACTION))
                return java.util.Optional.of("the consumer client's transactional actors perform no Metadata refresh of their own: actor " + m.actor() + " is a " + actors.get(m.actor()).role());
            if (actor == null) continue;
            var role = actors.get(actor).role();
            boolean group = role == ActorWorkload.Role.GROUP_TRANSACTION, producer = role == ActorWorkload.Role.TRANSACTIONAL_PRODUCER;
            String name = operation.getClass().getSimpleName();
            if (operation instanceof ActorWorkload.ProcessOne && !group)
                return java.util.Optional.of("the consumer client performs " + name + " for a transactional group client only: actor " + actor + " is a " + role);
            if (operation instanceof ActorWorkload.BeginTransaction && !group && !producer)
                return java.util.Optional.of("the consumer client performs " + name + " for a transactional group client or a transactional producer only: actor " + actor + " is a " + role);
            if ((operation instanceof ActorWorkload.EndTransaction || operation instanceof ActorWorkload.SettleTransaction || operation instanceof ActorWorkload.QueueProduce || operation instanceof ActorWorkload.AwaitAcks
                    || operation instanceof ActorWorkload.CommitAttempt || operation instanceof ActorWorkload.AbandonTransaction) && !producer)
                return java.util.Optional.of("the consumer client performs " + name + " for a transactional producer only: actor " + actor + " is a " + role);
            // ProduceAttempt is performed for a plain or transactional producer; a group client does not perform it
            if (operation instanceof ActorWorkload.ProduceAttempt && !producer && role != ActorWorkload.Role.PRODUCER && role != ActorWorkload.Role.IDEMPOTENT_PRODUCER)
                return java.util.Optional.of("the consumer client performs " + name + " for a producer or a transactional producer only: actor " + actor + " is a " + role);
            if (operation instanceof ActorWorkload.ResolveTransaction r) {
                if (!group && !producer) return java.util.Optional.of("the consumer client performs " + name + " for a transactional group client or a transactional producer only: actor " + actor + " is a " + role);
                if (group && (r.abortMillis() != 0 || r.lastRecord().isPresent()))
                    return java.util.Optional.of("the consumer client resolves a group client's transaction by committing the consumed position and the output: a final record or an abort budget of the resolution is not performed");
                if (producer && r.abortMillis() == 0)
                    return java.util.Optional.of("the consumer client resolves a transactional producer's transaction within an abort budget it is given: a resolution of a producer that states none is not performed");
            }
            if (operation instanceof ActorWorkload.RecoverTransaction r) {
                var prior = actors.get(r.priorActor());
                if (!group && !producer) return java.util.Optional.of("the consumer client performs " + name + " for a transactional group client or a transactional producer only: actor " + actor + " is a " + role);
                if (prior == null || prior.role() != role)
                    return java.util.Optional.of("the consumer client recovers the transaction of a client of the same kind: " + actor + " is a " + role + " and " + r.priorActor() + " is a " + (prior == null ? "none" : prior.role().toString()));
                if (group && r.record().isPresent())
                    return java.util.Optional.of("the consumer client recovers a group client's transaction by reprocessing the input: a recovery that sends a record of its own is not performed");
                if (producer && r.record().isEmpty())
                    return java.util.Optional.of("the consumer client recovers a transactional producer's transaction by sending the record of its own that the recovery states: a recovery that reprocesses an input is not performed");
            }
            // the application initialises its transactional identity where it begins: an initialisation that is to stay outstanding beside queued work until a checkpoint is another client
            if (operation instanceof ActorWorkload.BeginTransaction && producer) {
                int next = i + 1;
                boolean queued = false;
                while (next < operations.size() && operations.get(next) instanceof ActorWorkload.QueueProduce q && q.actor().equals(actor)) { queued = true; next++; }
                if (queued && next < operations.size() && operations.get(next) instanceof ActorWorkload.Checkpoint)
                    return java.util.Optional.of("the consumer client initialises the transactional identity of " + actor + " where it begins and waits for it: an initialisation left outstanding beside queued work until a checkpoint is not performed");
            }
        }
        return java.util.Optional.empty();
    }

    /** The Java client has no setting for a minimum interval between metadata refreshes: a plan that declares one is not performed faithfully, so it is refused and never run. */
    @Override public java.util.Optional<String> unsupported(studio.goodlabs.kafka.kestrel.domain.scenario.OperationRequest request, studio.goodlabs.kafka.kestrel.api.ExecutionTarget target) {
        if (transactionProblem(request).isPresent()) return transactionProblem(request);
        for (var actor : request.plan().actors())
            if (actor.role() == ActorWorkload.Role.SUBSCRIBED_CONSUMER) return java.util.Optional.of("the consumer client cannot subscribe to a topic without a group (actor " + actor.id() + "): the Java client has no ungrouped subscription");
        for (var actor : request.plan().actors())
            if (actor.metadataMinAgeMillis() != 0) return java.util.Optional.of("the consumer client cannot state a minimum metadata refresh age (actor " + actor.id() + "): the Java client has no such setting");
        for (var operation : request.plan().operations()) {
            if (operation instanceof ActorWorkload.OpenKeyedProducer keyed && keyed.metadataMinAgeMillis() != 0)
                return java.util.Optional.of("the consumer client cannot state a minimum metadata refresh age (actor " + keyed.actor() + "): the Java producer has no such setting");
            // the reader of a keyed batch is a manual group consumer of a group nothing has committed for: kfake answers its first OffsetFetch GROUP_ID_NOT_FOUND and the Java client treats that as fatal
            if (operation instanceof ActorWorkload.PollProduced poll)
                return java.util.Optional.of("the consumer client does not perform PollProduced (actor " + poll.actor() + "): its reader is a manual group consumer whose first OffsetFetch, for a group that has never committed, kfake answers GROUP_ID_NOT_FOUND and the Java client treats as fatal (#410)");
        }
        for (var operation : request.plan().operations())
            // the exact route over the controller the Metadata advertises is not an operation of this application (it administers topics through the Kafka Admin client only); the exact route
            // that addresses the controller directly is the engine's own negotiation (a plan that needs it needs a performer that declares the controller endpoint, which this one does not)
            if (operation instanceof ActorWorkload.TopicAdmin admin && admin.route() == ActorWorkload.AdminRoute.CONTROLLER)
                return java.util.Optional.of("the consumer client administers topics through the Kafka Admin client only: the exact " + admin.route() + " route, a retained exact-wire exchange with the controller, is not performed by this application");
        // The Java Admin client decodes the answer to a creation itself: against kfake, which answers a topic created without configuration with a null configuration list (a change
        // to kfake needs its own ADR-0018 authorisation, #379), it fails with a NullPointerException, so a creation through it is refused for that target and never run.
        if ("kfake".equals(target.backend()))
            for (var operation : request.plan().operations())
                if (operation instanceof ActorWorkload.CreateTopics || operation instanceof ActorWorkload.TopicAdmin t && t.kind() == ActorWorkload.TopicAdminKind.CREATE && t.route() == ActorWorkload.AdminRoute.NATIVE)
                    return java.util.Optional.of("the Java Admin client cannot create a topic against kfake: kfake answers a topic created without configuration with a null configuration list and the client fails with a NullPointerException decoding it (#379)");
        for (var operation : request.plan().operations()) {
            // the runtime an external action drives is a named client library at a named version, and it is the subject of the recipe: this application is built on the Kafka Java
            // client (3.9.2) and performs no other runtime, so it would qualify another client while claiming the named one
            if (operation instanceof ActorWorkload.ExternalOpen external)
                return java.util.Optional.of("the consumer client is the Kafka Java client 3.9.2 and cannot stand in for the external runtime " + external.runtime() + ", which is the subject of the recipe");
            // the Java producer exposes the throttle only as windowed metrics, never for the one request that observed it
            if (operation instanceof ActorWorkload.NativeTimedProduce)
                return java.util.Optional.of("the Java producer exposes no public per-request throttle observation, only windowed metrics, so the throttle one native Produce observed cannot be reported for that request (#534)");
            if (operation instanceof ActorWorkload.ControllerExchange controller && controller.create() && "kfake".equals(target.backend()))
                return java.util.Optional.of("the controller-routed creation goes through the Java Admin client, which cannot decode what kfake answers a creation with: a null configuration list, a NullPointerException decoding it (#379)");
        }
        for (var operation : request.plan().operations())
            if (operation instanceof ActorWorkload.ProtocolProbePair pair && probeCellProblem(pair).isPresent()) return probeCellProblem(pair);
        for (var operation : request.plan().operations()) {
            // the group member performs the exchanges that discover, join and sync; the others (commit, fetch, heartbeat, leave and the bounded recoveries) are not operations of it
            if (operation instanceof ActorWorkload.GroupExchange exchange && !java.util.Set.of(ActorWorkload.GroupOperation.DISCOVER, ActorWorkload.GroupOperation.JOIN_PHASE_ONE,
                    ActorWorkload.GroupOperation.JOIN, ActorWorkload.GroupOperation.SYNC).contains(exchange.operation()))
                return java.util.Optional.of("the consumer client's group member discovers its coordinator, joins and syncs over its own connection: the group exchange " + exchange.operation() + " is not performed by this application");
            if (operation instanceof ActorWorkload.WireMetadata metadata && (metadata.allowAutoCreation() || metadata.retryFreshTransport()))
                return java.util.Optional.of("the consumer client asks the exact Metadata of an existing topic: a request that creates the topic or retries it on a fresh transport is not performed by this application");
        }
        return OperationBinding.super.unsupported(request, target);
    }

    /**
     * Why this application cannot perform a paired protocol probe cell faithfully, empty when it can. Only the cells it builds are performed: Produce v9 to v12 on the partition leader
     * and ApiVersions v3 to v4 on a fresh connection, with a tag the request schema does not define; no other cell is approximated and none is run as another operation.
     */
    static java.util.Optional<String> probeCellProblem(ActorWorkload.ProtocolProbePair a) {
        boolean built = a.api() == 0 && a.version() >= 9 && a.version() <= 12 && a.route() == ActorWorkload.ProbeRoute.LEADER
                || a.api() == 18 && a.version() >= 3 && a.version() <= 4 && a.route() == ActorWorkload.ProbeRoute.CONNECTION_LOCAL;
        if (!built)
            return java.util.Optional.of("the consumer client performs the ProtocolProbePair cells Produce v9 to v12 on the leader and ApiVersions v3 to v4 on a fresh connection only: API " + a.api() + " v" + a.version()
                    + " via " + a.route() + " is not performed, and is never run as another operation");
        if (!tagIsUnknown(org.apache.kafka.common.protocol.ApiKeys.forId(a.api()), (short) a.version(), a.tag()))
            return java.util.Optional.of("the ProtocolProbePair tag " + a.tag().id() + " is not carried as an unknown extension of API " + a.api() + " v" + a.version()
                    + " by the Kafka Java client: the codec cannot carry its id or payload exactly");
        return java.util.Optional.empty();
    }

    private static boolean tagIsUnknown(org.apache.kafka.common.protocol.ApiKeys api, short version, studio.goodlabs.kafka.kestrel.domain.kafka.UnknownBodyTag tag) {
        try {
            var sent = api.messageType.newRequest();
            sent.unknownTaggedFields().add(new org.apache.kafka.common.protocol.types.RawTaggedField((int) tag.id(), tag.payload()));
            var cache = new org.apache.kafka.common.protocol.ObjectSerializationCache();
            var buffer = java.nio.ByteBuffer.allocate(sent.size(cache, version));
            sent.write(new org.apache.kafka.common.protocol.ByteBufferAccessor(buffer), cache, version);
            buffer.flip();
            var received = api.messageType.newRequest();
            received.read(new org.apache.kafka.common.protocol.ByteBufferAccessor(buffer), version);
            var unknown = received.unknownTaggedFields();
            return buffer.remaining() == 0 && unknown.size() == 1 && unknown.get(0).tag() == (int) tag.id() && java.util.Arrays.equals(unknown.get(0).data(), tag.payload());
        } catch (RuntimeException notCarried) {
            return false;
        }
    }

    @Override public Session open(ActorWorkload plan, BootstrapEndpoints endpoints, BindingContext context) { return new Run(plan, endpoints.asBootstrapServers()); }

    private final class Run implements Session {
        private final ActorWorkload plan;
        private final String bootstrap;
        private final Map<String, KafkaProducer<byte[], byte[]>> producers = new HashMap<>();
        private final Map<String, KafkaConsumer<byte[], byte[]>> consumers = new HashMap<>();
        private final Map<String, ProtocolWire> wires = new HashMap<>();
        private final Map<String, GroupMemberClient> members = new HashMap<>();
        private final Map<String, Integer> bound = new HashMap<>();
        private final List<ClientOperationReport.Receipt> sends = new ArrayList<>();
        private final List<KeyedBatchReport.Receipt> keyedBatches = new ArrayList<>();
        private final List<NativeConsumerReport.Receipt> polls = new ArrayList<>();
        private final List<ControlLaneReport.Receipt> control = new ArrayList<>();
        private final List<ActorWireReport.Response> responses = new ArrayList<>();
        private final List<ProducerOutcomeReport.Receipt> outcomes = new ArrayList<>();
        private final List<ActorReadReport.Read> reads = new ArrayList<>();
        private final Map<String, Admin> admins = new HashMap<>();
        private final Map<String, TransactionWireClient> transactions = new HashMap<>();
        private final Map<String, ClassicGroupWire> groupWires = new HashMap<>();
        private final List<ProtocolExchangeReport.Receipt> exchanges = new ArrayList<>();
        private final List<ApiVersionReport.Probe> versions = new ArrayList<>();
        private final List<ProtocolProbeReport.Receipt> probePairs = new ArrayList<>();
        private final Map<String, GroupTransactionClient> groupTransactions = new HashMap<>();
        private final Map<String, TransactionalProducerClient> producerTransactions = new HashMap<>();
        /** What each resolution of a transactional producer observed, by the action that made it: the receipt of a native resolution is reported by the settlement that completes it. */
        private final Map<ActionId, TransactionalProducerClient.Resolution> producerResolutions = new HashMap<>();
        /** The identity each exact Metadata reported for its topic, by the action that asked: a Fetch addressed by topic id names the Metadata it takes the identity from. */
        private final Map<ActionId, org.apache.kafka.common.Uuid> metadataIds = new HashMap<>();
        private org.apache.kafka.common.Uuid newestId;
        private final List<TopicIdFetchReport.Receipt> topicIdFetches = new ArrayList<>();
        /** The initializations that were started and not yet joined, by the action that started them: each runs on a thread of its own over the actor's own connection. */
        private final Map<ActionId, java.util.concurrent.Future<Integer>> initializations = new HashMap<>();
        private final java.util.concurrent.ExecutorService initWorkers = java.util.concurrent.Executors.newCachedThreadPool(r -> { var t = new Thread(r, "consumer-client-init"); t.setDaemon(true); return t; });
        private final Map<String, OverlappingInitReport.Init> lastInit = new HashMap<>();
        private final List<OverlappingInitReport.Init> initReceipts = new ArrayList<>();
        private final List<OverlappingInitReport.Probe> probeReceipts = new ArrayList<>();
        private final List<TransactionResolutionReport.Resolution> resolutions = new ArrayList<>();
        private final List<TransactionResolutionReport.Recovery> recoveries = new ArrayList<>();
        /** Whether each resolution the client made committed, by the action that made it: a recovery acts on what its original did. */
        private final Map<ActionId, Boolean> resolved = new HashMap<>();

        Run(ActorWorkload plan, String bootstrap) { this.plan = plan; this.bootstrap = bootstrap; }

        @Override public void execute(ActionId id, ActorWorkload.Action inputs) throws Exception {
            if (inputs instanceof ActorWorkload.Open open) open(open.actor());
            else if (inputs instanceof ActorWorkload.Close close) close(close.actor());
            else if (inputs instanceof ActorWorkload.Metadata refresh) producers.get(refresh.actor()).partitionsFor(plan.topic());
            else if (inputs instanceof ActorWorkload.OpenKeyedProducer open) openKeyedProducer(open);
            else if (inputs instanceof ActorWorkload.ProduceKeyed keyed) produceKeyed(id, keyed);
            else if (inputs instanceof ActorWorkload.Produce produce && isTransactionalProducer(produce.actor())) transactionalProduce(id, produce);
            else if (inputs instanceof ActorWorkload.QueueProduce queue) transactionalQueue(queue);
            else if (inputs instanceof ActorWorkload.AwaitAcks await) sends.add(new ClientOperationReport.Produced(id, await.actor(), producerTransactions.get(await.actor()).await(await.timeoutMillis())));
            else if (inputs instanceof ActorWorkload.EndTransaction end) endTransaction(id, end);
            else if (inputs instanceof ActorWorkload.SettleTransaction settle) settleTransaction(id, settle);
            else if (inputs instanceof ActorWorkload.Produce produce) produce(id, produce);
            else if (inputs instanceof ActorWorkload.OpenDirectConsumer direct) openDirect(direct);
            else if (inputs instanceof ActorWorkload.PollRecords poll) poll(id, poll);
            else if (inputs instanceof ActorWorkload.AwaitValues await) awaitValues(id, await);
            else if (inputs instanceof ActorWorkload.AwaitAssignment await) awaitAssignment(id, await);
            else if (inputs instanceof ActorWorkload.BindPartition bind) bindPartition(id, bind);
            else if (inputs instanceof ActorWorkload.CheckRevocations check) checkRevocations(id, check);
            else if (inputs instanceof ActorWorkload.CommitConsumed commit) commit(id, commit);
            else if (inputs instanceof ActorWorkload.WireConnect connect) connect(connect);
            else if (inputs instanceof ActorWorkload.WireListOffset ask) listOffset(id, ask);
            else if (inputs instanceof ActorWorkload.WireProduce produce) wireProduce(id, produce);
            else if (inputs instanceof ActorWorkload.ProbeApiVersions probe) probeApiVersions(id, probe);
            else if (inputs instanceof ActorWorkload.WireThrottleProbe probe) throttleProbe(id, probe);
            else if (inputs instanceof ActorWorkload.ProtocolProbePair pair) protocolProbe(id, pair);
            else if (inputs instanceof ActorWorkload.WireMetadata ask) wireMetadata(id, ask);
            else if (inputs instanceof ActorWorkload.NativeListOffset ask) nativeListOffset(id, ask);
            else if (inputs instanceof ActorWorkload.GroupExchange exchange) groupExchange(id, exchange);
            else if (inputs instanceof ActorWorkload.StageTransactionalOffset stage) stageTransactionalOffset(id, stage);
            else if (inputs instanceof ActorWorkload.StableOffsetFetch fetch) stableOffsetFetch(id, fetch);
            else if (inputs instanceof ActorWorkload.StartTransactionInit start) startTransactionInit(id, start);
            else if (inputs instanceof ActorWorkload.AwaitTransactionInit await) awaitTransactionInit(id, await);
            else if (inputs instanceof ActorWorkload.ProbeSupersededTransaction probe) probeSuperseded(id, probe);
            else if (inputs instanceof ActorWorkload.WirePartitionRead read && read.version() == 13) topicIdFetch(id, read);
            else if (inputs instanceof ActorWorkload.WirePartitionRead read && read.version() == 16) resolvedTopicIdFetch(id, read);
            else if (inputs instanceof ActorWorkload.WirePartitionRead read) partitionRead(id, read);
            else if (inputs instanceof ActorWorkload.CreateTopics create) createTopics(id, create);
            else if (inputs instanceof ActorWorkload.TopicAdmin admin) topicAdmin(id, admin);
            else if (inputs instanceof ActorWorkload.TransactionExchange exchange) transactionExchange(id, exchange);
            else if (inputs instanceof ActorWorkload.SeedRecord seed) seed(id, seed);
            else if (inputs instanceof ActorWorkload.BeginTransaction begin) beginTransaction(id, begin);
            else if (inputs instanceof ActorWorkload.ProcessOne process) processOne(id, process);
            else if (inputs instanceof ActorWorkload.ResolveTransaction resolve && isTransactionalProducer(resolve.actor())) resolveProducerTransaction(id, resolve);
            else if (inputs instanceof ActorWorkload.ResolveTransaction resolve) resolveTransaction(id, resolve);
            else if (inputs instanceof ActorWorkload.RecoverTransaction recover && isTransactionalProducer(recover.actor())) recoverProducerTransaction(id, recover);
            else if (inputs instanceof ActorWorkload.RecoverTransaction recover) recoverTransaction(id, recover);
            else if (inputs instanceof ActorWorkload.ProduceAttempt attempt) attempt(id, attempt);
            else if (inputs instanceof ActorWorkload.CommitAttempt commit) commitAttempt(id, commit);
            else if (inputs instanceof ActorWorkload.AbandonTransaction abandon) abandonTransaction(id, abandon);
            else if (inputs instanceof ActorWorkload.ReadValuesWindow window) window(id, window);
            else if (inputs instanceof ActorWorkload.Readback readback) reads.add(new ActorReadReport.Read(id, ActorReadReport.Kind.READBACK, readback.isolation(), 0, readTopic(readback.isolation())));
            else throw new UnsupportedOperationException(inputs.getClass().getSimpleName());
        }

        private Properties common(String actor) {
            var config = new Properties();
            config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
            config.put(CommonClientConfigs.CLIENT_ID_CONFIG, "consumer-client." + actor);
            return config;
        }

        private void open(String actor) throws IOException {
            var declared = plan.actors().stream().filter(a -> a.id().equals(actor)).findFirst().orElseThrow();
            switch (declared.role()) {
                case PRODUCER, IDEMPOTENT_PRODUCER -> {
                    var config = common(actor);
                    config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, declared.role() == ActorWorkload.Role.IDEMPOTENT_PRODUCER);
                    config.put(ProducerConfig.ACKS_CONFIG, "all");
                    producers.put(actor, new KafkaProducer<>(config, new ByteArraySerializer(), new ByteArraySerializer()));
                }
                case WIRE -> wires.put(actor, ProtocolWire.open(bootstrap, 20_000));
                case CLASSIC_GROUP_WIRE -> groupWires.put(actor, new ClassicGroupWire(declared.group(), plan.topic(), ProtocolWire.open(bootstrap, 20_000)));
                case CLASSIC_TRANSACTION_WIRE -> transactions.put(actor, new TransactionWireClient(declared.transactionalId(), plan.topic(), ProtocolWire.open(bootstrap, 20_000)));
                case GROUP_TRANSACTION -> groupTransactions.put(actor, groupTransaction(declared));
                case TRANSACTIONAL_PRODUCER -> producerTransactions.put(actor, transactionalProducer(declared));
                case CONSUMER -> {
                    // a member of the group the plan declares for it: it joins as it polls, and keeps its membership by the client's own heartbeat
                    var config = common(actor);
                    config.put(ConsumerConfig.GROUP_ID_CONFIG, declared.group());
                    config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
                    config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
                    config.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 500);
                    if (declared.cooperative()) config.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, org.apache.kafka.clients.consumer.CooperativeStickyAssignor.class.getName());
                    members.put(actor, new GroupMemberClient(actor, plan.topic(), new KafkaConsumer<byte[], byte[]>(config, new ByteArrayDeserializer(), new ByteArrayDeserializer())));
                }
                default -> throw new UnsupportedOperationException("the consumer client has no actor of role " + declared.role());
            }
        }

        private void openDirect(ActorWorkload.OpenDirectConsumer open) {
            var config = common(open.actor());
            config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
            config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, open.reset().name().toLowerCase(java.util.Locale.ROOT));
            config.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 500);
            if (open.maxPartitionBytes() != 0) config.put(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, open.maxPartitionBytes());
            if (open.metadataMaxAgeMillis() != 0) config.put(ConsumerConfig.METADATA_MAX_AGE_CONFIG, open.metadataMaxAgeMillis());
            var consumer = new KafkaConsumer<byte[], byte[]>(config, new ByteArrayDeserializer(), new ByteArrayDeserializer());
            consumers.put(open.actor(), consumer);
            var assigned = open.partitions().stream().map(p -> new TopicPartition(plan.topic(), p.partition())).toList();
            consumer.assign(assigned);
            for (var p : open.partitions()) {
                var entity = new TopicPartition(plan.topic(), p.partition());
                if (p.offset() == -2) consumer.seekToBeginning(List.of(entity));
                else if (p.offset() == -1) consumer.seekToEnd(List.of(entity));
                else consumer.seek(entity, p.offset());
            }
        }

        private void close(String actor) {
            var producer = producers.remove(actor);
            if (producer != null) producer.close(Duration.ofSeconds(5));
            var consumer = consumers.remove(actor);
            if (consumer != null) consumer.close(Duration.ofSeconds(10));
            var member = members.remove(actor);
            if (member != null) member.close();
            var wire = wires.remove(actor);
            if (wire != null) wire.close();
            var transaction = transactions.remove(actor);
            if (transaction != null) transaction.close();
            var groupWire = groupWires.remove(actor);
            if (groupWire != null) groupWire.close();
            var groupTransaction = groupTransactions.remove(actor);
            if (groupTransaction != null) groupTransaction.close();
            var producerTransaction = producerTransactions.remove(actor);
            if (producerTransaction != null) producerTransaction.close();
        }

        /** The longest operation the plan declares for transactions: the client's own calls take no deadline of their own, so this bounds how long one may block. */
        private long transactionBlockMillis() {
            long longest = 0;
            for (var operation : plan.operations()) {
                if (operation instanceof ActorWorkload.ProcessOne p) longest = Math.max(longest, p.timeoutMillis());
                if (operation instanceof ActorWorkload.ResolveTransaction r) longest = Math.max(longest, r.commitMillis());
                if (operation instanceof ActorWorkload.RecoverTransaction r) longest = Math.max(longest, r.timeoutMillis());
            }
            return longest == 0 ? 60_000 : longest;
        }

        private GroupTransactionClient groupTransaction(ActorWorkload.Actor declared) {
            return new GroupTransactionClient(bootstrap, declared.id(), declared.group(), declared.transactionalId(), declared.inputTopic(), declared.transactionTimeoutMillis(), transactionBlockMillis());
        }

        /** An independent producer of the application's setup places one record where the plan says and reports where it was acknowledged. */
        private void seed(ActionId id, ActorWorkload.SeedRecord request) throws Exception {
            var config = common("seed");
            config.put(ProducerConfig.ACKS_CONFIG, "all");
            config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, request.timeoutMillis());
            try (var producer = new KafkaProducer<byte[], byte[]>(config, new ByteArraySerializer(), new ByteArraySerializer())) {
                ClientOperationReport.Ack ack;
                try {
                    var metadata = producer.send(new ProducerRecord<>(request.topic(), request.partition(), null, request.value().getBytes(StandardCharsets.UTF_8))).get(request.timeoutMillis(), TimeUnit.MILLISECONDS);
                    ack = new ClientOperationReport.Ack(request.topic(), metadata.partition(), metadata.offset(), null, request.value(), "");
                } catch (java.util.concurrent.ExecutionException failed) {
                    ack = new ClientOperationReport.Ack(request.topic(), request.partition(), -1, null, request.value(), String.valueOf(failed.getCause()));
                }
                sends.add(new ClientOperationReport.Seeded(id, ack));
            }
        }

        /** Initialises the transactional identity of the client on first use and begins a transaction, reporting whether it began or what the client saw. */
        private void beginTransaction(ActionId id, ActorWorkload.BeginTransaction request) {
            try {
                if (isTransactionalProducer(request.actor())) producerTransactions.get(request.actor()).begin(); else groupTransactions.get(request.actor()).begin();
                sends.add(new ClientOperationReport.Began(id, request.actor(), java.util.Optional.empty(), ""));
            } catch (KafkaException refused) {
                sends.add(new ClientOperationReport.Began(id, request.actor(), java.util.Optional.empty(), String.valueOf(refused)));
            }
        }

        /** Consumes the next record of the group's input inside the open transaction and sends the declared output in it, reporting the record it consumed and where the output landed. */
        private void processOne(ActionId id, ActorWorkload.ProcessOne request) throws Exception {
            var done = groupTransactions.get(request.actor()).processOne(plan.topic(), request.output(), request.timeoutMillis());
            control.add(new ControlLaneReport.Processed(id, request.actor(), done.inputTopic(), done.inputPartition(), done.inputOffset(), done.input(), done.outputTopic(), done.outputPartition(), done.outputOffset(), request.output()));
        }

        /** Commits the output and the consumed position as one transaction and reports what the client saw: whether it committed and the error it met. */
        private void resolveTransaction(ActionId id, ActorWorkload.ResolveTransaction request) {
            // the defect claims a commit it never made: the transaction stays open and nothing the broker shows is the commit that is reported
            var commit = defect == Defect.RESOLVES_NOTHING ? new GroupTransactionClient.Commit(true, "")
                    : groupTransactions.get(request.actor()).resolve(request.commitMillis(), request.retryCommit());
            resolved.put(id, commit.committed());
            resolutions.add(new TransactionResolutionReport.Resolution(request.actor(), id, false, "", true, commit.committed(), commit.commitError(), false, ""));
        }

        /**
         * A fresh session of the declared recovering actor, under the transactional identity and the group of the original, acts only when the original did not commit: it reprocesses
         * the input, writes its output and commits. It reports whether it acted and the value it consumed, exactly as it received it.
         */
        private void recoverTransaction(ActionId id, ActorWorkload.RecoverTransaction request) throws Exception {
            boolean skipped = resolved.get(request.prior().id());
            java.util.Optional<String> consumed = java.util.Optional.empty();
            if (!skipped) {
                var declared = plan.actors().stream().filter(a -> a.id().equals(request.actor())).findFirst().orElseThrow();
                try (var fresh = groupTransaction(declared)) {
                    String value = GroupTransactionClient.recover(fresh, plan.topic(), request.output(), request.timeoutMillis());
                    consumed = switch (defect) {
                        case REPORTS_A_WRONG_CONSUMED_VALUE -> java.util.Optional.of(value + "-and-another");
                        case REPORTS_AN_EMPTY_CONSUMED_VALUE -> java.util.Optional.of("");
                        case OMITS_THE_CONSUMED_VALUE -> java.util.Optional.empty();
                        default -> java.util.Optional.of(value);
                    };
                }
            }
            recoveries.add(new TransactionResolutionReport.Recovery(request.actor(), id, request.prior().id(), skipped, !skipped, consumed));
        }

        private boolean isTransactionalProducer(String actor) {
            return plan.actors().stream().anyMatch(a -> a.id().equals(actor) && a.role() == ActorWorkload.Role.TRANSACTIONAL_PRODUCER);
        }

        /** The longest operation the plan declares for one transactional producer: the client's own commit, abort and identity calls take no deadline of their own, so this bounds how long one may block. */
        private long producerBlockMillis(String actor) {
            long longest = 0;
            for (var operation : plan.operations()) {
                if (operation instanceof ActorWorkload.Produce p && p.actor().equals(actor)) longest = Math.max(longest, p.timeoutMillis());
                if (operation instanceof ActorWorkload.AwaitAcks p && p.actor().equals(actor)) longest = Math.max(longest, p.timeoutMillis());
                if (operation instanceof ActorWorkload.ProduceAttempt p && p.actor().equals(actor)) longest = Math.max(longest, Math.max(p.timeoutMillis(), p.retryMillis()));
                if (operation instanceof ActorWorkload.CommitAttempt p && p.actor().equals(actor)) longest = Math.max(longest, p.timeoutMillis());
                if (operation instanceof ActorWorkload.AbandonTransaction p && p.actor().equals(actor)) longest = Math.max(longest, p.timeoutMillis());
                if (operation instanceof ActorWorkload.EndTransaction p && p.actor().equals(actor)) longest = Math.max(longest, Math.max(p.timeoutMillis(), p.retryMillis()));
                if (operation instanceof ActorWorkload.ResolveTransaction p && p.actor().equals(actor))
                    longest = Math.max(longest, Math.max(p.produceMillis() + (long) p.produceRetryMillis(), Math.max(p.commitMillis(), p.abortMillis())));
                if (operation instanceof ActorWorkload.RecoverTransaction p && p.actor().equals(actor)) longest = Math.max(longest, p.timeoutMillis());
            }
            return longest == 0 ? 120_000 : longest;
        }

        private TransactionalProducerClient transactionalProducer(ActorWorkload.Actor declared) {
            return new TransactionalProducerClient(bootstrap, declared.id(), declared.transactionalId(), declared.transactionTimeoutMillis(), producerBlockMillis(declared.id()));
        }

        private int partitionOf(ActorWorkload.Record record) {
            return record.partition() instanceof ActorWorkload.Bound named ? bound.get(named.name()) : ((ActorWorkload.Fixed) record.partition()).partition();
        }

        /** Sends each record inside the open transaction, one at a time, and reports where the broker acknowledged it or the error the client saw. */
        private void transactionalProduce(ActionId id, ActorWorkload.Produce request) throws Exception {
            var topic = plan.topicOf(request.topic());
            var acks = new ArrayList<ClientOperationReport.Ack>();
            for (var record : request.records())
                acks.add(producerTransactions.get(request.actor()).send(topic, partitionOf(record), record.key(), record.value(), request.timeoutMillis() == 0 ? 120_000 : request.timeoutMillis()));
            sends.add(new ClientOperationReport.Produced(id, request.actor(), acks));
        }

        /** Hands the records to the producer and returns at once; the acknowledgements are reported by the await that drains the queue. */
        private void transactionalQueue(ActorWorkload.QueueProduce request) {
            var topic = plan.topicOf(request.topic());
            for (var record : request.records()) producerTransactions.get(request.actor()).queue(topic, partitionOf(record), record.key(), record.value());
        }

        /** Commits or aborts the transaction as the action says, reporting the resolution it performed and the error it saw. */
        private void endTransaction(ActionId id, ActorWorkload.EndTransaction request) {
            // the defect commits what it was told to abort, and says so: the receipt names the resolution it performed
            boolean commit = request.commit() || defect == Defect.COMMITS_WHAT_IT_WAS_TOLD_TO_ABORT;
            var error = producerTransactions.get(request.actor()).end(commit, request.timeoutMillis(), request.retryMillis());
            sends.add(new ClientOperationReport.Ended(id, request.actor(), commit, java.util.Optional.empty(), error));
        }

        /**
         * Resolves the open transaction of a transactional producer within the budgets it is given: a final record if one is stated, then the commit. Nothing is reported where it stands: what the
         * resolution observed, with the abort a settlement may attempt, is reported by that settlement.
         */
        private void resolveProducerTransaction(ActionId id, ActorWorkload.ResolveTransaction request) {
            var client = producerTransactions.get(request.actor());
            if (!client.drained()) throw new IllegalStateException("ResolveTransaction needs an open transaction with no outstanding callbacks");
            if (defect == Defect.ABORTS_WHAT_IT_REPORTS_COMMITTED) client.settle(request.abortMillis());
            var observed = defect == Defect.ABORTS_WHAT_IT_REPORTS_COMMITTED
                    // the defect claims a commit it never made: it aborted the transaction instead, and nothing the broker shows is the commit that is reported
                    ? new TransactionalProducerClient.Resolution(request.lastRecord().isPresent(), "", true, true, "", request.abortMillis())
                    : client.resolve(plan.topic(), request.lastRecord().map(this::partitionOf).orElse(0), request.lastRecord().map(ActorWorkload.Record::value).orElse(null),
                            request.produceMillis(), request.produceRetryMillis(), request.commitMillis(), request.retryCommit(), request.abortMillis());
            resolved.put(id, observed.committed());
            producerResolutions.put(id, observed);
        }

        /** Aborts the transaction a resolution did not commit (a committed resolution is left as it is) and reports what the whole resolution observed. */
        private void settleTransaction(ActionId id, ActorWorkload.SettleTransaction request) {
            var observed = producerResolutions.get(request.prior().id());
            if (observed == null) throw new IllegalStateException("no resolution at " + request.prior().id());
            boolean abort = !observed.committed();
            String abortError = abort ? producerTransactions.get(request.actor()).settle(observed.abortMillis()) : "";
            resolutions.add(new TransactionResolutionReport.Resolution(request.actor(), request.prior().id(), observed.produced(), observed.produceError(), observed.commitAttempted(), observed.committed(),
                    observed.commitError(), abort, abortError));
        }

        /** A fresh producer of the declared recovering actor, under the transactional identity of the original, acts only when the original did not commit: it sends the record the recovery states and commits. */
        private void recoverProducerTransaction(ActionId id, ActorWorkload.RecoverTransaction request) throws Exception {
            boolean skipped = resolved.get(request.prior().id());
            if (!skipped && defect != Defect.RECOVERS_NOTHING) {
                var declared = plan.actors().stream().filter(a -> a.id().equals(request.actor())).findFirst().orElseThrow();
                try (var fresh = transactionalProducer(declared)) {
                    var record = request.record().orElseThrow();
                    TransactionalProducerClient.recover(fresh, plan.topic(), partitionOf(record), record.value(), request.timeoutMillis());
                }
            }
            recoveries.add(new TransactionResolutionReport.Recovery(request.actor(), id, request.prior().id(), skipped, !skipped, java.util.Optional.empty()));
        }

        /**
         * A native producer that leaves the partition to the Kafka Java client's default key partitioner (the plan's one-in-flight, idempotent-free profile), bounded by the metadata age the
         * action declares. The client has no setting for a minimum interval between metadata refreshes, so an action that declares one is refused at preflight and never run.
         */
        private void openKeyedProducer(ActorWorkload.OpenKeyedProducer open) {
            var config = common(open.actor());
            config.put(ProducerConfig.ACKS_CONFIG, "all");
            config.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 1);
            if (open.metadataMaxAgeMillis() != 0) config.put(ProducerConfig.METADATA_MAX_AGE_CONFIG, open.metadataMaxAgeMillis());
            producers.put(open.actor(), new KafkaProducer<>(config, new ByteArraySerializer(), new ByteArraySerializer()));
        }

        /**
         * Sends the declared records in batches, in order, and reports the partition and offset every acknowledgement named. It stops after the first complete batch at which every
         * destination the action sends until has acknowledged a record, never replays a send and never reports a record that was not acknowledged: a batch with a failed send ends the
         * operation and is not reported (the records it did write are in the log, where the independent evidence finds them).
         */
        private void produceKeyed(ActionId id, ActorWorkload.ProduceKeyed request) throws Exception {
            var producer = producers.get(request.actor());
            // the topic the batch addresses (the primary topic unless it names another), which the receipt names
            var reported = plan.topicOf(request.topic());
            var topic = defect == Defect.PRODUCES_TO_THE_PRIMARY_TOPIC ? plan.topic() : reported;
            var acknowledged = new ArrayList<KeyedBatchReport.Record>();
            var visited = new java.util.HashSet<Integer>();
            for (int start = 0; start < request.records().size() && defect != Defect.SENDS_NO_KEYED_RECORDS; start += request.batchSize()) {
                var batch = request.records().subList(start, start + request.batchSize());
                var futures = new ArrayList<java.util.concurrent.Future<org.apache.kafka.clients.producer.RecordMetadata>>();
                for (var record : batch)
                    futures.add(producer.send(new ProducerRecord<>(topic, record.key().getBytes(StandardCharsets.UTF_8), record.value().getBytes(StandardCharsets.UTF_8))));
                var landed = new ArrayList<KeyedBatchReport.Record>();
                try {
                    for (int i = 0; i < batch.size(); i++) {
                        var metadata = futures.get(i).get(request.timeoutMillis(), TimeUnit.MILLISECONDS);
                        landed.add(new KeyedBatchReport.Record(metadata.partition(), metadata.offset(), batch.get(i).key(), batch.get(i).value()));
                    }
                } catch (java.util.concurrent.ExecutionException failed) {
                    break;
                }
                acknowledged.addAll(landed);
                for (var record : landed) visited.add(record.partition());
                if (!request.untilPartitions().isEmpty() && visited.containsAll(request.untilPartitions())) break;
            }
            if (defect == Defect.SENDS_NO_KEYED_RECORDS) {
                // a plausible account of a send that never happened: the records spread over the partitions in turn, batch by batch, until the destinations the action sends until are covered
                var next = new java.util.HashMap<Integer, Long>();
                for (int start = 0; start < request.records().size(); start += request.batchSize()) {
                    for (int i = start; i < start + request.batchSize(); i++) {
                        int partition = i % request.partitionLimit();
                        acknowledged.add(new KeyedBatchReport.Record(partition, next.merge(partition, 1L, Long::sum) - 1, request.records().get(i).key(), request.records().get(i).value()));
                        visited.add(partition);
                    }
                    if (!request.untilPartitions().isEmpty() && visited.containsAll(request.untilPartitions())) break;
                }
            }
            if (defect == Defect.REPORTS_A_WRONG_KEYED_PARTITION)
                acknowledged.replaceAll(r -> new KeyedBatchReport.Record((r.partition() + 1) % request.partitionLimit(), r.offset(), r.key(), r.value()));
            keyedBatches.add(new KeyedBatchReport.Receipt(request.actor(), id, reported, acknowledged));
        }

        private void produce(ActionId id, ActorWorkload.Produce produce) throws Exception {
            var topic = plan.topicOf(produce.topic());
            var acks = new ArrayList<ClientOperationReport.Ack>();
            for (var record : produce.records()) {
                int partition = record.partition() instanceof ActorWorkload.Bound named ? bound.get(named.name()) : ((ActorWorkload.Fixed) record.partition()).partition();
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

        /** Polls until the request's stop condition (a number of records, or an error) or its deadline, and reports what it received and the errors it raised. */
        private void poll(ActionId id, ActorWorkload.PollRecords request) {
            var consumer = consumers.get(request.actor());
            var seen = new ArrayList<NativeConsumerReport.Record>();
            var errors = new ArrayList<String>();
            var codes = new ArrayList<Integer>();
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(request.timeoutMillis());
            while (defect != Defect.SKIPS_THE_POLL && System.nanoTime() < deadline && !(request.untilError() ? !errors.isEmpty() : seen.size() >= request.records())) {
                try {
                    for (var record : consumer.poll(Duration.ofNanos(Math.max(1, Math.min(deadline - System.nanoTime(), TimeUnit.MILLISECONDS.toNanos(200)))))) {
                        long offset = record.offset() + (defect == Defect.REPORTS_SHIFTED_OFFSETS ? 1 : 0);
                        seen.add(new NativeConsumerReport.Record(record.partition(), offset, new String(record.value(), StandardCharsets.UTF_8)));
                    }
                } catch (KafkaException refusal) {
                    // an error the client raised is the observation, with the Kafka error it maps to; one that maps to none is not an answer and ends the operation
                    int code = refusal instanceof OffsetOutOfRangeException ? Errors.OFFSET_OUT_OF_RANGE.code() : Errors.forException(refusal).code();
                    if (!request.tolerateErrors() || code == Errors.UNKNOWN_SERVER_ERROR.code()) throw refusal;
                    errors.add(refusal.getClass().getName());
                    codes.add(code);
                }
            }
            polls.add(new NativeConsumerReport.Poll(request.actor(), id, seen, errors, codes));
        }

        /** Polls until every value has been received or the deadline passes, and reports every value the member has received so far and the errors it saw. */
        private void awaitValues(ActionId id, ActorWorkload.AwaitValues request) throws InterruptedException {
            var member = members.get(request.actor());
            member.awaitOrDeadline(() -> member.received().containsAll(request.values()), request.timeoutMillis());
            control.add(new ControlLaneReport.Values(id, request.actor(), member.received(), member.errorsSoFar()));
        }

        /** Waits until the named members hold disjoint, non-empty assignments that together cover the partitions asked for, then reports what each holds. */
        private void awaitAssignment(ActionId id, ActorWorkload.AwaitAssignment request) throws Exception {
            var first = members.get(request.actors().get(0));
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(request.timeoutMillis());
            while (!covers(request)) {
                long left = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
                if (left <= 0) break; // what each member holds is reported, and the definition's statement judges whether it is the coverage required
                first.awaitOrDeadline(() -> covers(request), Math.min(left, 50));
            }
            var report = new ArrayList<ControlLaneReport.Member>();
            for (var actor : request.actors()) report.add(new ControlLaneReport.Member(actor, held(actor, request.partitions())));
            control.add(new ControlLaneReport.Assignment(id, report));
        }

        private boolean covers(ActorWorkload.AwaitAssignment request) {
            var all = new java.util.TreeSet<Integer>();
            int total = 0;
            for (var actor : request.actors()) {
                var owned = members.get(actor).assignment();
                if (owned.isEmpty()) return false;
                total += owned.size();
                all.addAll(owned);
            }
            return all.size() == total && total == request.partitions();
        }

        /** The partitions the member holds, as it reports them. */
        private List<Integer> held(String actor, int partitions) {
            return defect == Defect.CLAIMS_EVERY_PARTITION ? java.util.stream.IntStream.range(0, partitions).boxed().toList() : members.get(actor).assignment();
        }

        /** Gives the single partition the member owns a name the plan's later requests use. */
        private void bindPartition(ActionId id, ActorWorkload.BindPartition request) {
            var owned = members.get(request.actor()).assignment();
            if (owned.size() != 1 || bound.putIfAbsent(request.name(), owned.get(0)) != null) throw new IllegalStateException("a binding needs exactly one owned partition and a new name");
            control.add(new ControlLaneReport.PartitionBinding(id, request.actor(), request.name(), owned));
        }

        /** The revocation callbacks the member has been given so far. */
        private void checkRevocations(ActionId id, ActorWorkload.CheckRevocations request) {
            control.add(new ControlLaneReport.Revocations(id, request.actor(), defect == Defect.HIDES_THE_REVOCATIONS ? List.of() : members.get(request.actor()).revocationsSoFar()));
        }

        private void commit(ActionId id, ActorWorkload.CommitConsumed request) throws Exception {
            members.get(request.actor()).commit(request.timeoutMillis());
            polls.add(new NativeConsumerReport.Commit(request.actor(), id));
        }

        /** The connection of a wire actor to the broker that leads the partition: Metadata asked on any broker, then the leader's own address. */
        private void connect(ActorWorkload.WireConnect request) throws IOException {
            var wire = wires.get(request.actor());
            var topic = request.routeTopic().isEmpty() ? plan.topic() : request.routeTopic();
            var metadata = wire.call(MetadataResponse.class, ApiKeys.METADATA, (short) 9, new MetadataRequest.Builder(List.of(topic), false), request.timeoutMillis());
            var entry = metadata.data().topics().find(topic);
            if (entry == null) throw new IOException("the Metadata response does not name " + topic);
            int leader = entry.partitions().stream().filter(p -> p.partitionIndex() == request.partition()).findFirst().orElseThrow(() -> new IOException("no such partition")).leaderId();
            MetadataResponseData.MetadataResponseBroker broker = metadata.data().brokers().find(leader);
            if (broker == null) throw new IOException("the Metadata response does not name the leader " + leader);
            wires.put(request.actor(), wire.moveTo(broker.host() + ":" + broker.port(), request.timeoutMillis()));
        }

        /** One ListOffsets request at the version it was handed: the error the broker answered and the offset it gave. */
        private void listOffset(ActionId id, ActorWorkload.WireListOffset request) throws IOException {
            var partition = new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(request.partition()).setTimestamp(request.timestamp()).setCurrentLeaderEpoch(-1);
            var topic = new ListOffsetsRequestData.ListOffsetsTopic().setName(plan.topicOf(request.topic())).setPartitions(List.of(partition));
            var builder = ListOffsetsRequest.Builder.forConsumer(true, IsolationLevel.READ_UNCOMMITTED).setTargetTimes(List.of(topic));
            var response = wires.get(request.actor()).call(ListOffsetsResponse.class, ApiKeys.LIST_OFFSETS, (short) request.version(), builder, request.timeoutMillis());
            var answered = response.data().topics().get(0).partitions().stream().filter(p -> p.partitionIndex() == request.partition()).findFirst()
                    .orElseThrow(() -> new IOException("the ListOffsets response does not name partition " + request.partition()));
            long offset = answered.offset() + (answered.offset() >= 0 && defect == Defect.REPORTS_SHIFTED_OFFSETS ? 1 : 0);
            responses.add(new ActorWireReport.Response(id, ActorWireReport.Kind.LIST_OFFSET, List.of((int) answered.errorCode()),
                    offset >= 0 ? OptionalLong.of(offset) : OptionalLong.empty()));
        }

        /**
         * One exact exchange of the transaction protocol (FindCoordinator, InitProducerId, AddPartitionsToTxn, Produce, EndTxn) on the writer's own sockets: the error the broker
         * answered, and for a successful InitProducerId the identity it issued, exactly as received. Nothing is retried.
         */
        private void transactionExchange(ActionId id, ActorWorkload.TransactionExchange request) throws IOException {
            var writer = transactions.get(request.actor());
            int timeout = request.timeoutMillis();
            int error;
            if (defect == Defect.SKIPS_THE_TRANSACTION_REQUEST) {
                // nothing is sent: every exchange is reported accepted, with an identity of its own making
                error = 0;
                responses.add(new ActorWireReport.Response(id, ActorWireReport.Kind.TRANSACTION, List.of(0), OptionalLong.empty(),
                        request.operation() == ActorWorkload.TransactionOperation.INIT ? java.util.Optional.of(new ActorWireReport.Response.Identity(1000, 0)) : java.util.Optional.empty()));
                return;
            }
            error = switch (request.operation()) {
                case DISCOVER -> writer.discover(timeout);
                case INIT -> writer.init(request.version().orElse(3), request.transactionTimeoutMillis().orElse(60_000), timeout);
                case ENROL -> writer.enrol(timeout);
                case PRODUCE -> writer.produce(request.value(), timeout);
                case END -> writer.end(request.commit().orElseThrow(), request.epochDelta(), request.version().orElse(3), timeout);
            };
            var identity = request.operation() == ActorWorkload.TransactionOperation.INIT && error == 0
                    ? java.util.Optional.of(new ActorWireReport.Response.Identity(writer.producerId(), writer.epoch())) : java.util.Optional.<ActorWireReport.Response.Identity>empty();
            responses.add(new ActorWireReport.Response(id, ActorWireReport.Kind.TRANSACTION, List.of(defect == Defect.ACCEPTS_EVERY_TRANSACTION_REQUEST ? 0 : error), OptionalLong.empty(), identity));
        }

        private Admin admin(String actor, int timeoutMillis) {
            return admins.computeIfAbsent(actor, id -> {
                var config = common(id);
                config.put("default.api.timeout.ms", timeoutMillis);
                config.put("request.timeout.ms", Math.min(timeoutMillis, 30_000));
                return Admin.create(config);
            });
        }

        /** The Kafka error a per-resource future completed with: zero on success, the client's mapping otherwise; a failure that is not a Kafka answer ends the operation. */
        private int outcome(KafkaFuture<?> future, long deadlineNanos) throws Exception {
            try {
                future.get(Math.max(1, deadlineNanos - System.nanoTime()), TimeUnit.NANOSECONDS);
                return 0;
            } catch (java.util.concurrent.ExecutionException failure) {
                var cause = failure.getCause();
                if (cause instanceof org.apache.kafka.common.errors.TimeoutException || !(cause instanceof org.apache.kafka.common.errors.ApiException)) throw failure;
                var error = Errors.forException(cause);
                if (error == Errors.UNKNOWN_SERVER_ERROR) throw failure;
                return defect == Defect.ACCEPTS_EVERY_ADMIN_REQUEST ? 0 : error.code();
            }
        }

        /** One native multi-resource CreateTopics request, never split per topic: each resource's own verdict, as the client received it. */
        private void createTopics(ActionId id, ActorWorkload.CreateTopics request) throws Exception {
            if (defect == Defect.SKIPS_THE_ADMIN_REQUEST) {
                exchanges.add(new ProtocolExchangeReport.Admin(request.actor(), id, request.topics().stream().map(t -> new ProtocolExchangeReport.Verdict(t.topic(), 0, java.util.Optional.empty())).toList(),
                        ProtocolExchangeReport.Route.NATIVE, java.util.OptionalInt.empty()));
                return;
            }
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(request.timeoutMillis());
            var result = admin(request.actor(), request.timeoutMillis()).createTopics(
                    request.topics().stream().map(t -> new NewTopic(t.topic(), java.util.Optional.of(t.partitions()), java.util.Optional.<Short>empty())).toList(),
                    new CreateTopicsOptions().validateOnly(request.validateOnly()).timeoutMs(request.timeoutMillis()));
            var verdicts = new ArrayList<ProtocolExchangeReport.Verdict>();
            for (var t : request.topics()) verdicts.add(new ProtocolExchangeReport.Verdict(t.topic(), outcome(result.values().get(t.topic()), deadline), java.util.Optional.empty()));
            exchanges.add(new ProtocolExchangeReport.Admin(request.actor(), id, verdicts, ProtocolExchangeReport.Route.NATIVE, java.util.OptionalInt.empty()));
        }

        /** One native administration request over every resource it names, with each resource's own verdict (and, for a description, the value it reported). */
        private void topicAdmin(ActionId id, ActorWorkload.TopicAdmin request) throws Exception {
            if (defect == Defect.SKIPS_THE_ADMIN_REQUEST) {
                exchanges.add(new ProtocolExchangeReport.Admin(request.actor(), id, request.resources().stream().map(r -> new ProtocolExchangeReport.Verdict(r.topic(), 0,
                        request.kind() == ActorWorkload.TopicAdminKind.DESCRIBE_CONFIG ? java.util.Optional.of("") : java.util.Optional.<String>empty())).toList(), ProtocolExchangeReport.Route.NATIVE, java.util.OptionalInt.empty()));
                return;
            }
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(request.timeoutMillis());
            var admin = admin(request.actor(), request.timeoutMillis());
            var verdicts = new ArrayList<ProtocolExchangeReport.Verdict>();
            switch (request.kind()) {
                case CREATE -> {
                    var result = admin.createTopics(request.resources().stream().map(r -> new NewTopic(r.topic(), java.util.Optional.of(r.partitions()), java.util.Optional.<Short>empty())).toList(),
                            new CreateTopicsOptions().validateOnly(request.validateOnly()).timeoutMs(request.timeoutMillis()));
                    for (var r : request.resources()) verdicts.add(new ProtocolExchangeReport.Verdict(r.topic(), outcome(result.values().get(r.topic()), deadline), java.util.Optional.empty()));
                }
                case DELETE -> {
                    var result = admin.deleteTopics(request.resources().stream().map(ActorWorkload.TopicAdminResource::topic).toList(), new org.apache.kafka.clients.admin.DeleteTopicsOptions().timeoutMs(request.timeoutMillis()));
                    for (var r : request.resources()) verdicts.add(new ProtocolExchangeReport.Verdict(r.topic(), outcome(result.topicNameValues().get(r.topic()), deadline), java.util.Optional.empty()));
                }
                case EXPAND -> {
                    var counts = new java.util.LinkedHashMap<String, NewPartitions>();
                    for (var r : request.resources()) counts.put(r.topic(), NewPartitions.increaseTo(r.partitions()));
                    var result = admin.createPartitions(counts, new org.apache.kafka.clients.admin.CreatePartitionsOptions().validateOnly(request.validateOnly()).timeoutMs(request.timeoutMillis()));
                    for (var r : request.resources()) verdicts.add(new ProtocolExchangeReport.Verdict(r.topic(), outcome(result.values().get(r.topic()), deadline), java.util.Optional.empty()));
                }
                case SET_CONFIG -> {
                    var changes = new java.util.LinkedHashMap<ConfigResource, java.util.Collection<AlterConfigOp>>();
                    for (var r : request.resources()) changes.put(new ConfigResource(ConfigResource.Type.TOPIC, r.topic()), List.of(new AlterConfigOp(new ConfigEntry(r.configKey(), r.configValue()), AlterConfigOp.OpType.SET)));
                    var result = admin.incrementalAlterConfigs(changes, new org.apache.kafka.clients.admin.AlterConfigsOptions().validateOnly(request.validateOnly()).timeoutMs(request.timeoutMillis()));
                    for (var r : request.resources()) verdicts.add(new ProtocolExchangeReport.Verdict(r.topic(), outcome(result.values().get(new ConfigResource(ConfigResource.Type.TOPIC, r.topic())), deadline), java.util.Optional.empty()));
                }
                case DESCRIBE_CONFIG -> {
                    var result = admin.describeConfigs(request.resources().stream().map(r -> new ConfigResource(ConfigResource.Type.TOPIC, r.topic())).toList(),
                            new org.apache.kafka.clients.admin.DescribeConfigsOptions().timeoutMs(request.timeoutMillis()));
                    for (var r : request.resources()) {
                        var key = new ConfigResource(ConfigResource.Type.TOPIC, r.topic());
                        int error = outcome(result.values().get(key), deadline);
                        var entry = error != 0 ? null : result.values().get(key).get().get(r.configKey());
                        verdicts.add(new ProtocolExchangeReport.Verdict(r.topic(), error, error != 0 ? java.util.Optional.empty() : java.util.Optional.of(entry == null || entry.value() == null ? "" : entry.value())));
                    }
                }
            }
            exchanges.add(new ProtocolExchangeReport.Admin(request.actor(), id, verdicts, ProtocolExchangeReport.Route.NATIVE, java.util.OptionalInt.empty()));
        }

        private static String hex(org.apache.kafka.common.Uuid id) { return "%016x%016x".formatted(id.getMostSignificantBits(), id.getLeastSignificantBits()); }

        /**
         * One exact Metadata request for the topic at the version it was handed, on the actor's own connection: the error the broker answered for the topic, each partition's error, leader and
         * replicas, the brokers and the identity of the topic, as received. The identity is kept to address a later Fetch that names this Metadata.
         */
        private void wireMetadata(ActionId id, ActorWorkload.WireMetadata request) throws IOException {
            var response = wires.get(request.actor()).call(MetadataResponse.class, ApiKeys.METADATA, (short) request.version(),
                    new MetadataRequest.Builder(List.of(request.topic()), false, (short) request.version(), (short) request.version()), request.timeoutMillis());
            var topic = response.data().topics().stream().filter(t -> request.topic().equals(t.name())).findFirst()
                    .orElseThrow(() -> new IOException("the Metadata response does not name " + request.topic()));
            var partitions = topic.partitions().stream().map(p -> new ProtocolExchangeReport.Partition(p.partitionIndex(), p.errorCode(), p.leaderId(), p.replicaNodes(), p.offlineReplicas())).toList();
            var brokers = response.data().brokers().stream().map(b -> b.nodeId()).sorted().toList();
            boolean named = topic.errorCode() == 0 && request.version() >= 10;
            if (named) {
                metadataIds.put(id, topic.topicId());
                newestId = topic.topicId();
            }
            exchanges.add(new ProtocolExchangeReport.Metadata(request.actor(), id, request.topic(), topic.errorCode(), partitions, brokers, named ? hex(topic.topicId()) : "", java.util.OptionalInt.empty()));
        }

        /**
         * One Fetch addressed by the identity the named Metadata reported, from the offset it was handed, with no wait: the identity it addressed, the error the broker answered for the
         * partition, the high watermark it reported, the size of the records it carried and the value of each of them, exactly as received.
         */
        private void topicIdFetch(ActionId id, ActorWorkload.WirePartitionRead request) throws IOException {
            var addressed = metadataIds.get(request.metadata().orElseThrow().id());
            if (addressed == null) throw new IOException("the Metadata the Fetch names reported no identity for the topic: nothing to address");
            var reported = defect == Defect.REPORTS_THE_CURRENT_TOPIC_ID && newestId != null ? newestId : addressed;
            if (defect == Defect.FETCHES_NOTHING) {
                topicIdFetches.add(new TopicIdFetchReport.Receipt(request.actor(), id, request.partition(), hex(reported), 0, 0L, 0, List.of()));
                return;
            }
            var part = new org.apache.kafka.common.requests.FetchRequest.PartitionData(addressed, request.fetchOffset(), -1L, 1024 * 1024,
                    request.currentEpoch() < 0 ? java.util.Optional.empty() : java.util.Optional.of(request.currentEpoch()));
            var builder = org.apache.kafka.common.requests.FetchRequest.Builder.forConsumer((short) 13, 0, 0, Map.of(new TopicPartition(plan.topicOf(request.topic()), request.partition()), part));
            var response = wires.get(request.actor()).call(org.apache.kafka.common.requests.FetchResponse.class, ApiKeys.FETCH, (short) 13, builder, request.timeoutMillis());
            var answered = response.data().responses().stream().filter(t -> addressed.equals(t.topicId())).flatMap(t -> t.partitions().stream()).filter(p -> p.partitionIndex() == request.partition()).toList();
            if (answered.size() != 1) throw new IOException("the Fetch response does not name partition " + request.partition() + " of the topic id exactly once");
            var partition = answered.get(0);
            int bytes = 0;
            var values = new ArrayList<String>();
            if (partition.records() instanceof org.apache.kafka.common.record.Records records) {
                bytes = records.sizeInBytes();
                for (var batch : records.batches())
                    for (var record : batch) {
                        if (record.value() == null) continue;
                        var value = StandardCharsets.UTF_8.decode(record.value().duplicate()).toString();
                        if (value.length() > TopicIdFetchReport.Extent.MAX_VALUE_LENGTH || values.size() >= TopicIdFetchReport.Extent.MAX_VALUES)
                            throw new IOException("the records the Fetch answered cannot be reported value by value: a value longer than " + TopicIdFetchReport.Extent.MAX_VALUE_LENGTH + " characters or more than " + TopicIdFetchReport.Extent.MAX_VALUES + " records");
                        values.add(value);
                    }
            }
            int error = defect == Defect.ACCEPTS_EVERY_READ ? 0 : partition.errorCode();
            topicIdFetches.add(new TopicIdFetchReport.Receipt(request.actor(), id, request.partition(), hex(reported), error, partition.highWatermark(), bytes, values));
        }

        /**
         * One Fetch addressed by an identity the application found itself (v16): its own Metadata (v12) for the topic on the actor's connection, then one Fetch by the identity that answered,
         * from the start of the partition with no wait, at the leader epoch it was handed. The receipt names the identity the application found and the error the broker answered for
         * the partition; it carries no extent, the records are not this operation's observation.
         */
        private void resolvedTopicIdFetch(ActionId id, ActorWorkload.WirePartitionRead request) throws IOException {
            if (request.operation() != ActorWorkload.PartitionReadOperation.FETCH) throw new IOException("only a Fetch is addressed by a topic id");
            var topicName = plan.topicOf(request.topic());
            var wire = wires.get(request.actor());
            var metadata = wire.call(MetadataResponse.class, ApiKeys.METADATA, (short) 12, new MetadataRequest.Builder(List.of(topicName), false, (short) 12, (short) 12), request.timeoutMillis());
            var named = metadata.data().topics().stream().filter(t -> topicName.equals(t.name())).findFirst()
                    .orElseThrow(() -> new IOException("the Metadata response does not name " + topicName));
            if (named.errorCode() != 0 || org.apache.kafka.common.Uuid.ZERO_UUID.equals(named.topicId())) throw new IOException("the cluster names no identity for " + topicName + " (error " + named.errorCode() + ")");
            var found = named.topicId();
            var reported = defect == Defect.REPORTS_A_FOREIGN_TOPIC_ID ? new org.apache.kafka.common.Uuid(~found.getMostSignificantBits(), ~found.getLeastSignificantBits()) : found;
            if (defect == Defect.FETCHES_NOTHING) {
                topicIdFetches.add(new TopicIdFetchReport.Receipt(request.actor(), id, request.partition(), hex(reported), 0, java.util.Optional.empty()));
                return;
            }
            var part = new org.apache.kafka.common.requests.FetchRequest.PartitionData(found, 0L, -1L, 1024 * 1024,
                    request.currentEpoch() < 0 ? java.util.Optional.empty() : java.util.Optional.of(request.currentEpoch()));
            var builder = org.apache.kafka.common.requests.FetchRequest.Builder.forConsumer((short) 16, 0, 0, Map.of(new TopicPartition(topicName, request.partition()), part));
            var response = wire.call(org.apache.kafka.common.requests.FetchResponse.class, ApiKeys.FETCH, (short) 16, builder, request.timeoutMillis());
            var answered = response.data().responses().stream().filter(t -> found.equals(t.topicId())).flatMap(t -> t.partitions().stream()).filter(p -> p.partitionIndex() == request.partition()).toList();
            if (answered.size() != 1) throw new IOException("the Fetch response does not name partition " + request.partition() + " of the topic id exactly once");
            int error = defect == Defect.ACCEPTS_EVERY_READ ? 0 : answered.get(0).errorCode();
            topicIdFetches.add(new TopicIdFetchReport.Receipt(request.actor(), id, request.partition(), hex(reported), error, java.util.Optional.empty()));
        }

        /** One exact group exchange on the member's own connection: the error the coordinator answered, exactly as received. */
        private void groupExchange(ActionId id, ActorWorkload.GroupExchange request) throws IOException {
            var member = groupWires.get(request.actor());
            int t = request.timeoutMillis();
            int error = switch (request.operation()) {
                case DISCOVER -> member.discover(t);
                case JOIN_PHASE_ONE -> member.join(true, t);
                case JOIN -> member.join(false, t);
                case SYNC -> member.sync(t);
                default -> throw new UnsupportedOperationException("the group exchange " + request.operation() + " is not performed");
            };
            responses.add(new ActorWireReport.Response(id, ActorWireReport.Kind.GROUP, List.of(error), OptionalLong.empty()));
        }

        /**
         * A pending transactional offset: the transaction actor ties the group to its transaction (AddOffsetsToTxn at its own coordinator) and commits the offset (TxnOffsetCommit over the
         * group member's connection to its coordinator), both with the identity it was issued. It reports the two answers.
         */
        private void stageTransactionalOffset(ActionId id, ActorWorkload.StageTransactionalOffset request) throws IOException {
            var writer = transactions.get(request.transactionActor());
            var member = groupWires.get(request.groupActor());
            var group = plan.actors().stream().filter(a -> a.id().equals(request.groupActor())).findFirst().orElseThrow().group();
            int add;
            int commit;
            if (defect == Defect.STAGES_NOTHING) {
                add = 0;
                commit = 0;
            } else {
                add = writer.addOffsets(group, request.timeoutMillis());
                commit = add == 0 ? writer.commitOffset(member.connection(), group, request.offset(), request.timeoutMillis()) : -1;
            }
            outcomes.add(new ProducerOutcomeReport.StagedOffset(request.transactionActor(), id, request.groupActor(), writer.producerId(), writer.epoch(), add, Math.max(commit, 0)));
        }

        /** An OffsetFetch with the stable requirement on the member's coordinator connection; an unstable answer is asked again, within the budget, only when the request says so. */
        private void stableOffsetFetch(ActionId id, ActorWorkload.StableOffsetFetch request) throws Exception {
            var member = groupWires.get(request.actor());
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(request.timeoutMillis());
            int attempts = 0;
            while (true) {
                attempts++;
                var read = member.fetchStable((int) Math.max(1, TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime())));
                if (request.retryUnstable() && read[1] == 88 && System.nanoTime() < deadline) {
                    Thread.sleep(100);
                    continue;
                }
                if (defect == Defect.REPORTS_A_PENDING_OFFSET_AS_STABLE && read[1] == 88) read = new long[] {0, 0, 6};
                outcomes.add(new ProducerOutcomeReport.StableOffset(request.actor(), id, (int) read[0], (int) read[1], read[1] == 0 && read[0] == 0 ? OptionalLong.of(read[2]) : OptionalLong.empty(), attempts));
                return;
            }
        }

        /** Starts an InitProducerId on the actor's own connection and returns at once: the answer is joined by the action that names this one, and may arrive long after other connections have acted. */
        private void startTransactionInit(ActionId id, ActorWorkload.StartTransactionInit request) {
            var writer = transactions.get(request.actor());
            if (defect == Defect.SKIPS_THE_TRANSACTION_REQUEST) {
                initializations.put(id, java.util.concurrent.CompletableFuture.completedFuture(0));
                return;
            }
            initializations.put(id, initWorkers.submit(() -> writer.init(3, 60_000, request.timeoutMillis())));
        }

        /** Joins the initialization that was started and reports the answer the broker gave and, when it issued one, the identity, exactly as received. */
        private void awaitTransactionInit(ActionId id, ActorWorkload.AwaitTransactionInit request) throws Exception {
            var started = java.util.Objects.requireNonNull(initializations.remove(request.start().id()), "no outstanding initialization at " + request.start().id());
            int error = started.get(timeoutOf(request.start().id()) + 5_000L, TimeUnit.MILLISECONDS);
            var writer = transactions.get(request.actor());
            boolean skipped = defect == Defect.SKIPS_THE_TRANSACTION_REQUEST;
            if (defect == Defect.ACCEPTS_EVERY_TRANSACTION_REQUEST) error = 0;
            var receipt = new OverlappingInitReport.Init(request.actor(), id, request.start().id(), error,
                    error == 0 ? OptionalLong.of(skipped ? 1000 : writer.producerId()) : OptionalLong.empty(), error == 0 ? java.util.OptionalInt.of(skipped ? 0 : writer.epoch()) : java.util.OptionalInt.empty());
            initReceipts.add(receipt);
            lastInit.put(request.actor(), receipt);
        }

        private int timeoutOf(ActionId start) {
            for (var planned : plan.actions())
                if (planned.id().equals(start) && planned.action() instanceof ActorWorkload.StartTransactionInit init) return init.timeoutMillis();
            throw new IllegalStateException("the plan holds no initialization " + start);
        }

        /** With only the identity an older initialization actually returned, enrols, produces and commits; an initialization that was refused sends nothing. */
        private void probeSuperseded(ActionId id, ActorWorkload.ProbeSupersededTransaction request) throws IOException {
            var init = java.util.Objects.requireNonNull(lastInit.get(request.actor()), "no initialization receipt for " + request.actor());
            var codes = new ArrayList<Integer>();
            if (init.error() == 0 && defect != Defect.SKIPS_THE_TRANSACTION_REQUEST) {
                var writer = transactions.get(request.actor());
                codes.add(writer.enrol(request.timeoutMillis()));
                codes.add(writer.produce(request.value(), request.timeoutMillis()));
                codes.add(writer.end(true, 0, 3, request.timeoutMillis()));
            } else if (init.error() == 0) {
                // nothing is sent: the three answers a refused stale writer would have had are reported
                codes.addAll(List.<Integer>of(0, (int) Errors.INVALID_PRODUCER_EPOCH.code(), (int) Errors.INVALID_PRODUCER_EPOCH.code()));
            }
            probeReceipts.add(new OverlappingInitReport.Probe(request.actor(), id, codes));
        }

        /** The first or the last offset of a partition as the direct consumer's own client reports it, bounded by the request's deadline. */
        private void nativeListOffset(ActionId id, ActorWorkload.NativeListOffset request) {
            var topic = plan.topicOf(request.topic());
            var entity = new TopicPartition(defect == Defect.LISTS_THE_PRIMARY_TOPIC ? plan.topic() : topic, request.partition());
            var consumer = consumers.get(request.actor());
            var bound = Duration.ofMillis(request.timeoutMillis());
            var offsets = request.timestamp() == -2 ? consumer.beginningOffsets(List.of(entity), bound) : consumer.endOffsets(List.of(entity), bound);
            long offset = java.util.Objects.requireNonNull(offsets.get(entity), "the client reported no offset") + (defect == Defect.REPORTS_SHIFTED_OFFSETS ? 1 : 0);
            polls.add(new NativeConsumerReport.ListOffset(request.actor(), id, topic, request.partition(), offset));
        }

        /**
         * The product action at a checkpoint of an incarnation recipe: the application asks the cluster, with its own administration client, which identity the topic names now, and keeps
         * that as its pointer. It is the application's claim of its own state; the cluster's topology is what the recipe's witnesses read beside it.
         */
        @Override public InterventionReceipt intervene(InterventionContext context) throws Exception {
            if (!PERSIST_TOPIC_IDENTITY.equals(context.choice().actionId())) throw new UnsupportedOperationException("the consumer client performs no intervention " + context.choice().actionId());
            try (var admin = Admin.create(common("pointer"))) {
                var described = admin.describeTopics(List.of(plan.topic())).allTopicNames().get(context.bound().toMillis(), TimeUnit.MILLISECONDS).get(plan.topic());
                pointers.add(context.checkpoint() + "=" + hex(described.topicId()));
            }
            return new InterventionReceipt(context.choice());
        }

        /**
         * One name-addressed partition read at the version and leader epoch it was handed: a Fetch from offset zero, or a ListOffsets for the latest offset. The error the broker
         * answered for the partition is the whole observation. An epoch the request's version has no field for is never silently dropped.
         */
        private void partitionRead(ActionId id, ActorWorkload.WirePartitionRead request) throws IOException {
            var topicName = plan.topicOf(request.topic());
            int error;
            if (request.operation() == ActorWorkload.PartitionReadOperation.FETCH) {
                if (request.currentEpoch() >= 0 && request.version() < 9) throw new IOException("Fetch version " + request.version() + " has no leader epoch: the exchange is refused instead of sent without it");
                var part = new org.apache.kafka.common.requests.FetchRequest.PartitionData(org.apache.kafka.common.Uuid.ZERO_UUID, 0L, -1L, 1024 * 1024,
                        request.currentEpoch() < 0 ? java.util.Optional.empty() : java.util.Optional.of(request.currentEpoch()));
                var builder = org.apache.kafka.common.requests.FetchRequest.Builder.forConsumer((short) request.version(), 500, 1, Map.of(new TopicPartition(topicName, request.partition()), part));
                var response = wires.get(request.actor()).call(org.apache.kafka.common.requests.FetchResponse.class, ApiKeys.FETCH, (short) request.version(), builder, request.timeoutMillis());
                var answered = response.data().responses().stream().filter(t -> topicName.equals(t.topic())).flatMap(t -> t.partitions().stream()).filter(p -> p.partitionIndex() == request.partition()).toList();
                if (answered.size() != 1) throw new IOException("the Fetch response does not name partition " + request.partition() + " exactly once");
                error = answered.get(0).errorCode();
            } else {
                if (request.currentEpoch() >= 0 && request.version() < 4) throw new IOException("ListOffsets version " + request.version() + " has no leader epoch: the exchange is refused instead of sent without it");
                var partition = new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(request.partition()).setTimestamp(-1L).setCurrentLeaderEpoch(request.currentEpoch());
                var topic = new ListOffsetsRequestData.ListOffsetsTopic().setName(topicName).setPartitions(List.of(partition));
                var builder = ListOffsetsRequest.Builder.forConsumer(true, IsolationLevel.READ_UNCOMMITTED).setTargetTimes(List.of(topic));
                var response = wires.get(request.actor()).call(ListOffsetsResponse.class, ApiKeys.LIST_OFFSETS, (short) request.version(), builder, request.timeoutMillis());
                error = response.data().topics().stream().filter(t -> topicName.equals(t.name())).flatMap(t -> t.partitions().stream()).filter(p -> p.partitionIndex() == request.partition()).findFirst()
                        .orElseThrow(() -> new IOException("the ListOffsets response does not name partition " + request.partition())).errorCode();
            }
            responses.add(new ActorWireReport.Response(id, ActorWireReport.Kind.PARTITION_READ, List.of(defect == Defect.ACCEPTS_EVERY_READ ? 0 : error), OptionalLong.empty()));
        }

        /** One Produce request at the version it was handed, with one record, on the connection to the leader of the partition: the error the broker answered for the partition. */
        /** One ApiVersions request on the actor's own connection: the range the broker advertised for each API asked about, exactly as received. */
        private void probeApiVersions(ActionId id, ActorWorkload.ProbeApiVersions request) throws IOException {
            var ranges = new ArrayList<ApiVersionReport.Range>();
            if (defect == Defect.PROBES_NOTHING) {
                // nothing is sent: a range that looks plausible is reported for every API asked about
                for (int api : request.apis()) ranges.add(new ApiVersionReport.Range(api, 0, 3));
            } else {
                var response = wires.get(request.actor()).call(ApiVersionsResponse.class, ApiKeys.API_VERSIONS, (short) 3, new ApiVersionsRequest.Builder(), request.timeoutMillis());
                if (response.data().errorCode() != 0) throw new IOException("the ApiVersions response is an error: " + response.data().errorCode());
                for (int api : request.apis()) {
                    var advertised = response.data().apiKeys().stream().filter(k -> k.apiKey() == api).findFirst()
                            .orElseThrow(() -> new IOException("the ApiVersions response does not advertise API " + api));
                    ranges.add(defect == Defect.REPORTS_A_WRONG_PROBE_ANSWER ? new ApiVersionReport.Range(api, 0, 0) : new ApiVersionReport.Range(api, advertised.minVersion(), advertised.maxVersion()));
                }
            }
            versions.add(new ApiVersionReport.Probe(request.actor(), id, ranges));
        }

        /**
         * The paired exact-version probe: the same operation twice, on two independent namespaces, once with an unknown flexible-version body tag. Each leg establishes its own
         * transactional identity and group enrolment (FindCoordinator, InitProducerId, AddPartitionsToTxn, AddOffsetsToTxn) on sockets of its own, sends the measured request once on a
         * fresh connection that has made the ordinary ApiVersions handshake (ApiVersions itself needs none), and ends the transaction. It reports what it observed on each leg.
         */
        private void protocolProbe(ActionId id, ActorWorkload.ProtocolProbePair pair) throws Exception {
            // a cell this application does not build is refused, never run as another operation (the engine's admission asks first; this is the invariant when it is not asked)
            var problem = probeCellProblem(pair);
            if (problem.isPresent()) throw new UnsupportedOperationException(problem.get());
            var plain = probeLeg(pair, pair.plainTopic(), false);
            var tagged = probeLeg(pair, pair.taggedTopic(), true);
            if (defect == Defect.REPORTS_A_WRONG_PROBE_ANSWER)
                // the application claims that the tag changed the outcome of the measured request
                tagged = new ProtocolProbeReport.Leg(tagged.api(), tagged.version(), tagged.topic(), tagged.topicId(), tagged.producerId(), tagged.producerEpoch(), tagged.broker(), tagged.endpoint(),
                        tagged.tag(), tagged.requestDigest(), tagged.commitCodes(), tagged.enrolCodes(), List.of(42));
            probePairs.add(new ProtocolProbeReport.Receipt(pair.actor(), id, plain, tagged));
        }

        private ProtocolProbeReport.Leg probeLeg(ActorWorkload.ProtocolProbePair pair, String topic, boolean tagged) throws Exception {
            int timeout = pair.timeoutMillis();
            var tag = tagged ? java.util.Optional.of(pair.tag()) : java.util.Optional.<studio.goodlabs.kafka.kestrel.domain.kafka.UnknownBodyTag>empty();
            if (defect == Defect.PROBES_NOTHING) {
                // nothing is sent: a leg that looks plausible is reported for each side
                var digest = sha256(("assumed-" + topic).getBytes(StandardCharsets.UTF_8));
                return new ProtocolProbeReport.Leg(pair.api(), pair.version(), topic, digest.substring(0, 32), tagged ? 1001 : 1000, 0, pair.api() == 0 ? 0 : -1, bootstrap.split(",")[0], tag, digest, List.of(0), List.of(0, 0), List.of(0));
            }
            try (var identity = new TransactionWireClient(topic + "-transaction", topic, ProtocolWire.open(bootstrap, timeout))) {
                var route = identity.route(timeout);
                if (identity.discover(timeout) != 0) throw new IOException("the transaction coordinator was not found for " + topic);
                if (identity.init(3, 60_000, timeout) != 0) throw new IOException("no producer identity was issued for " + topic);
                var enrol = List.of(identity.enrol(timeout), identity.addOffsets(topic + "-group", timeout));
                org.apache.kafka.common.requests.AbstractRequest request;
                int response;
                String endpoint;
                int broker;
                if (pair.api() == 0) {
                    try (var wire = ProtocolWire.open(route.address(), timeout)) {
                        // a fresh connection that has made the ordinary handshake, as a client does before its first request
                        if (wire.call(ApiVersionsResponse.class, ApiKeys.API_VERSIONS, (short) 3, new ApiVersionsRequest.Builder(), timeout).data().errorCode() != 0) throw new IOException("the handshake was refused");
                        var records = MemoryRecords.withTransactionalRecords(org.apache.kafka.common.record.RecordBatch.CURRENT_MAGIC_VALUE, 0L, org.apache.kafka.common.compress.Compression.NONE,
                                identity.producerId(), identity.epoch(), 0, org.apache.kafka.common.record.RecordBatch.NO_PARTITION_LEADER_EPOCH, new SimpleRecord(("probe-" + topic).getBytes(StandardCharsets.UTF_8)));
                        var data = new ProduceRequestData().setTransactionalId(topic + "-transaction").setAcks((short) -1).setTimeoutMs(timeout);
                        data.topicData().add(new ProduceRequestData.TopicProduceData().setName(topic).setPartitionData(List.of(new ProduceRequestData.PartitionProduceData().setIndex(0).setRecords(records))));
                        var built = ProduceRequest.forMagic(org.apache.kafka.common.record.RecordBatch.CURRENT_MAGIC_VALUE, data).build((short) pair.version());
                        if (tagged) built.data().unknownTaggedFields().add(new org.apache.kafka.common.protocol.types.RawTaggedField((int) pair.tag().id(), pair.tag().payload()));
                        request = built;
                        var answered = wire.call(ProduceResponse.class, ApiKeys.PRODUCE, (short) pair.version(), prebuilt(ApiKeys.PRODUCE, built), timeout);
                        response = answered.data().responses().stream().filter(t -> topic.equals(t.name())).flatMap(t -> t.partitionResponses().stream()).filter(p -> p.index() == 0)
                                .findFirst().orElseThrow(() -> new IOException("the Produce response does not name partition 0")).errorCode();
                    }
                    broker = route.broker();
                    endpoint = route.address();
                } else {
                    try (var wire = ProtocolWire.open(bootstrap, timeout)) {
                        var built = new ApiVersionsRequest.Builder().build((short) pair.version());
                        if (tagged) built.data().unknownTaggedFields().add(new org.apache.kafka.common.protocol.types.RawTaggedField((int) pair.tag().id(), pair.tag().payload()));
                        request = built;
                        response = wire.call(ApiVersionsResponse.class, ApiKeys.API_VERSIONS, (short) pair.version(), prebuilt(ApiKeys.API_VERSIONS, built), timeout).data().errorCode();
                    }
                    broker = -1;
                    endpoint = bootstrap.split(",")[0];
                }
                var body = request.serialize();
                var bytes = new byte[body.remaining()];
                body.duplicate().get(bytes);
                var commit = List.of(identity.end(true, 0, 3, timeout));
                return new ProtocolProbeReport.Leg(pair.api(), pair.version(), topic, route.topicId(), identity.producerId(), identity.epoch(), broker, endpoint, tag, sha256(bytes), commit, enrol, List.of(response));
            }
        }

        /** A builder that hands the request exactly as built, with the tag the probe added, so the connection serializes it and nothing else. */
        private <R extends org.apache.kafka.common.requests.AbstractRequest> org.apache.kafka.common.requests.AbstractRequest.Builder<R> prebuilt(ApiKeys api, R request) {
            return new org.apache.kafka.common.requests.AbstractRequest.Builder<R>(api) {
                @Override public R build(short version) { return request; }
                @Override public String toString() { return "prebuilt " + api; }
            };
        }

        private String sha256(byte[] bytes) {
            try { return java.util.HexFormat.of().formatHex(java.security.MessageDigest.getInstance("SHA-256").digest(bytes)); }
            catch (java.security.NoSuchAlgorithmException impossible) { throw new IllegalStateException(impossible); }
        }

        /** One exact Produce v7, Fetch v12 or Metadata v12 on the connection to the leader: the throttle the response carried, exactly as received. */
        private void throttleProbe(ActionId id, ActorWorkload.WireThrottleProbe request) throws IOException {
            int millis;
            if (defect == Defect.PROBES_NOTHING) millis = 1234; // nothing is sent: the throttle the application assumes
            else {
                int answered = switch (request.api()) {
                    case PRODUCE -> produceThrottle(request);
                    case FETCH -> fetchThrottle(request);
                    case METADATA -> metadataThrottle(request);
                };
                millis = defect == Defect.REPORTS_A_WRONG_PROBE_ANSWER ? 0 : answered;
            }
            exchanges.add(new ProtocolExchangeReport.Throttle(request.actor(), id, millis));
        }

        private int produceThrottle(ActorWorkload.WireThrottleProbe request) throws IOException {
            var partition = new ProduceRequestData.PartitionProduceData().setIndex(request.partition())
                    .setRecords(MemoryRecords.withRecords(org.apache.kafka.common.compress.Compression.NONE, new SimpleRecord(request.value().getBytes(StandardCharsets.UTF_8))));
            var topic = new ProduceRequestData.TopicProduceData().setName(plan.topic()).setPartitionData(List.of(partition));
            var data = new ProduceRequestData().setAcks((short) -1).setTimeoutMs(request.timeoutMillis()).setTopicData(new ProduceRequestData.TopicProduceDataCollection(List.of(topic).iterator()));
            return wires.get(request.actor()).call(ProduceResponse.class, ApiKeys.PRODUCE, (short) request.version(),
                    new ProduceRequest.Builder((short) request.version(), (short) request.version(), data), request.timeoutMillis()).data().throttleTimeMs();
        }

        /** A name-addressed Fetch from offset zero that returns at once (it waits for nothing), so that the throttle the response carried is the whole observation. */
        private int fetchThrottle(ActorWorkload.WireThrottleProbe request) throws IOException {
            var part = new org.apache.kafka.common.requests.FetchRequest.PartitionData(org.apache.kafka.common.Uuid.ZERO_UUID, 0L, -1L, 1024 * 1024, java.util.Optional.empty());
            var builder = org.apache.kafka.common.requests.FetchRequest.Builder.forConsumer((short) request.version(), 0, 0, Map.of(new TopicPartition(plan.topic(), request.partition()), part));
            var response = wires.get(request.actor()).call(org.apache.kafka.common.requests.FetchResponse.class, ApiKeys.FETCH, (short) request.version(), builder, request.timeoutMillis());
            var named = response.data().responses().stream().filter(t -> plan.topic().equals(t.topic())).flatMap(t -> t.partitions().stream()).filter(p -> p.partitionIndex() == request.partition()).count();
            if (named != 1) throw new IOException("the Fetch response does not name partition " + request.partition() + " exactly once");
            return response.data().throttleTimeMs();
        }

        /** A Metadata request that names the topic: the throttle the response carried. */
        private int metadataThrottle(ActorWorkload.WireThrottleProbe request) throws IOException {
            var response = wires.get(request.actor()).call(MetadataResponse.class, ApiKeys.METADATA, (short) request.version(), new MetadataRequest.Builder(List.of(plan.topic()), false), request.timeoutMillis());
            if (response.data().topics().find(plan.topic()) == null) throw new IOException("the Metadata response does not name " + plan.topic());
            return response.data().throttleTimeMs();
        }

        private void wireProduce(ActionId id, ActorWorkload.WireProduce request) throws IOException {
            var partition = new ProduceRequestData.PartitionProduceData().setIndex(request.partition())
                    .setRecords(MemoryRecords.withRecords(org.apache.kafka.common.compress.Compression.NONE, new SimpleRecord(request.value().getBytes(StandardCharsets.UTF_8))));
            var topic = new ProduceRequestData.TopicProduceData().setName(plan.topicOf(request.topic())).setPartitionData(List.of(partition));
            var data = new ProduceRequestData().setAcks((short) -1).setTimeoutMs(request.timeoutMillis()).setTopicData(new ProduceRequestData.TopicProduceDataCollection(List.of(topic).iterator()));
            var response = wires.get(request.actor()).call(ProduceResponse.class, ApiKeys.PRODUCE, (short) request.version(),
                    new ProduceRequest.Builder((short) request.version(), (short) request.version(), data), request.timeoutMillis());
            var answered = response.data().responses().stream().flatMap(t -> t.partitionResponses().stream()).filter(p -> p.index() == request.partition()).findFirst()
                    .orElseThrow(() -> new IOException("the Produce response does not name partition " + request.partition()));
            responses.add(new ActorWireReport.Response(id, ActorWireReport.Kind.PRODUCE, List.of(defect == Defect.ACCEPTS_EVERY_PRODUCE ? 0 : (int) answered.errorCode()), OptionalLong.empty()));
        }

        /**
         * One native ProduceAttempt: on a transactional producer it sends inside the open transaction (with the request's retry bound), and on a plain producer it sends once
         * (or retries within the bound). What the client reported is the receipt; nothing the experiment expects is.
         */
        private void attempt(ActionId id, ActorWorkload.ProduceAttempt request) throws Exception {
            var topic = request.topic().isEmpty() ? plan.topic() : request.topic();
            // Fixed or a BindPartition name: other partition forms are not declared on Record. The key is preserved exactly as supplied.
            int partition = partitionOf(request.record());
            var key = request.record().key();
            var value = request.record().value();
            if (isTransactionalProducer(request.actor())) {
                outcomes.add(producerTransactions.get(request.actor()).attempt(request.actor(), id, topic, partition, key, value, request.timeoutMillis(), request.retryMillis()));
                return;
            }
            var producer = producers.get(request.actor());
            if (request.retryMillis() != 0) {
                long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(request.retryMillis());
                while (true) {
                    try {
                        producer.send(new ProducerRecord<>(topic, partition, key == null ? null : key.getBytes(StandardCharsets.UTF_8), value.getBytes(StandardCharsets.UTF_8)))
                                .get(Math.max(1, request.timeoutMillis()), TimeUnit.MILLISECONDS);
                        outcomes.add(new ProducerOutcomeReport.Attempt(request.actor(), id, topic, partition, true, "", java.util.OptionalInt.empty(), false));
                        return;
                    } catch (java.util.concurrent.ExecutionException failed) {
                        if (!(failed.getCause() instanceof KafkaException) || System.nanoTime() >= deadline) throw failed;
                    } catch (KafkaException refused) {
                        if (System.nanoTime() >= deadline) throw refused;
                    }
                    TimeUnit.MILLISECONDS.sleep(200);
                }
            }
            try {
                producer.send(new ProducerRecord<>(topic, partition, key == null ? null : key.getBytes(StandardCharsets.UTF_8), value.getBytes(StandardCharsets.UTF_8)))
                        .get(request.timeoutMillis(), TimeUnit.MILLISECONDS);
                outcomes.add(new ProducerOutcomeReport.Attempt(request.actor(), id, topic, partition, true, "", java.util.OptionalInt.empty(), false));
            } catch (java.util.concurrent.ExecutionException failed) {
                var cause = failed.getCause();
                int code = cause instanceof KafkaException refusal ? Errors.forException(refusal).code() : -1;
                outcomes.add(new ProducerOutcomeReport.Attempt(request.actor(), id, topic, partition, false, String.valueOf(cause), code > 0 ? java.util.OptionalInt.of(code) : java.util.OptionalInt.empty(), false));
            } catch (java.util.concurrent.TimeoutException | InterruptedException expired) {
                throw new IllegalStateException(expired);
            }
        }

        /** Attempts the commit of the open transaction within the operation's timeout and reports what became of it; a refusal leaves the producer for an abandon. */
        private void commitAttempt(ActionId id, ActorWorkload.CommitAttempt request) {
            outcomes.add(producerTransactions.get(request.actor()).commitAttempt(request.actor(), id, request.timeoutMillis()));
        }

        /** Disposes of a failed or fenced producer; an optional abort is an attempt only, bounded by the operation's timeout. */
        private void abandonTransaction(ActionId id, ActorWorkload.AbandonTransaction request) {
            String abortError = producerTransactions.remove(request.actor()).abandon(request.attemptAbort(), request.timeoutMillis());
            sends.add(new ClientOperationReport.Abandoned(id, request.actor(), request.attemptAbort(), abortError));
        }

        /** The values a fresh consumer of the partition receives over the whole interval it is asked to read for, reported against the witness the request names. */
        private void window(ActionId id, ActorWorkload.ReadValuesWindow request) {
            var topic = request.topic().isEmpty() ? plan.topic() : request.topic();
            var entity = new TopicPartition(topic, request.partition());
            var config = common("window");
            config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
            config.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, request.isolation() == studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_COMMITTED ? "read_committed" : "read_uncommitted");
            var seen = new ArrayList<ActorReadReport.ObservedRecord>();
            long started = System.nanoTime();
            try (var consumer = new KafkaConsumer<byte[], byte[]>(config, new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
                consumer.assign(List.of(entity));
                consumer.seekToBeginning(List.of(entity));
                long end = started + TimeUnit.MILLISECONDS.toNanos(request.durationMillis());
                while (System.nanoTime() < end)
                    for (var record : consumer.poll(Duration.ofNanos(Math.max(1, Math.min(end - System.nanoTime(), TimeUnit.MILLISECONDS.toNanos(200)))))) {
                        seen.add(new ActorReadReport.ObservedRecord(record.topic(), record.partition(), record.offset(), record.key() == null ? null : new String(record.key(), StandardCharsets.UTF_8), new String(record.value(), StandardCharsets.UTF_8)));
                    }
            }
            // a window is the client's own read of the partition whether or not it names an independent witness: the definition compares it with the witness
            reads.add(new ActorReadReport.Read(id, ActorReadReport.Kind.READ_WINDOW, request.isolation(), TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started), seen));
        }

        /** What the application's own consumer receives from the start of every partition up to where the log ended when it looked. */
        private List<ActorReadReport.ObservedRecord> readTopic(studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation isolation) {
            var config = common("readback");
            config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
            config.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, isolation == studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_COMMITTED ? "read_committed" : "read_uncommitted");
            var seen = new ArrayList<ActorReadReport.ObservedRecord>();
            try (var consumer = new KafkaConsumer<byte[], byte[]>(config, new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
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

        @Override public List<WorkloadObservations> reports() {
            var reports = new ArrayList<WorkloadObservations>();
            if (!sends.isEmpty()) reports.add(new ClientOperationReport(sends));
            if (!keyedBatches.isEmpty()) reports.add(new KeyedBatchReport(keyedBatches));
            if (!polls.isEmpty()) reports.add(new NativeConsumerReport(polls));
            if (!control.isEmpty()) reports.add(new ControlLaneReport(control));
            if (!responses.isEmpty()) reports.add(new ActorWireReport(responses));
            if (!outcomes.isEmpty()) reports.add(new ProducerOutcomeReport(outcomes));
            if (!reads.isEmpty()) reports.add(new ActorReadReport(reads));
            if (!exchanges.isEmpty()) reports.add(new ProtocolExchangeReport(exchanges));
            if (!versions.isEmpty()) reports.add(new ApiVersionReport(versions));
            if (!probePairs.isEmpty()) reports.add(new ProtocolProbeReport(probePairs));
            if (!topicIdFetches.isEmpty()) reports.add(new TopicIdFetchReport(topicIdFetches));
            if (!initReceipts.isEmpty() || !probeReceipts.isEmpty()) reports.add(new OverlappingInitReport(initReceipts, probeReceipts));
            if (!resolutions.isEmpty() || !recoveries.isEmpty()) reports.add(new TransactionResolutionReport(resolutions, recoveries));
            return reports;
        }

        @Override public void close() {
            producers.values().forEach(p -> p.close(Duration.ofSeconds(5)));
            producers.clear();
            consumers.values().forEach(c -> c.close(Duration.ofSeconds(10)));
            consumers.clear();
            members.values().forEach(GroupMemberClient::close);
            members.clear();
            wires.values().forEach(ProtocolWire::close);
            wires.clear();
            admins.values().forEach(a -> a.close(Duration.ofSeconds(5)));
            admins.clear();
            initWorkers.shutdownNow();
            groupWires.values().forEach(ClassicGroupWire::close);
            groupWires.clear();
            transactions.values().forEach(TransactionWireClient::close);
            transactions.clear();
            groupTransactions.values().forEach(GroupTransactionClient::close);
            groupTransactions.clear();
            producerTransactions.values().forEach(TransactionalProducerClient::close);
            producerTransactions.clear();
        }
    }
}
