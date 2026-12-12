// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.identity.TopicRef;

import studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKind;
import studio.goodlabs.kafka.kestrel.domain.kafka.GroupOffsetResult;
import studio.goodlabs.kafka.kestrel.domain.kafka.PartitionOffsetResult;
import studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorRoute;

import java.util.*;

/** A finite client-side operation plan. Actors may run concurrently while the control lane
 * advances in declaration order. The scenario runner still owns faults, witnesses and verdicts.
 * No backend connection is an actor. A checkpoint stops the control lane, not background polling
 * or outstanding Produce operations. */
public record ActorWorkload(String topic, List<Actor> actors, List<PlannedAction> actions, List<String> interventionCheckpoints, int initiallyAbsentPartitions) {
    public enum Role { PRODUCER, CONSUMER, TRANSACTIONAL_PRODUCER, IDEMPOTENT_PRODUCER, WIRE, CLASSIC_GROUP_WIRE, CLASSIC_TRANSACTION_WIRE, GROUP_TRANSACTION, DIRECT_CONSUMER, SUBSCRIBED_CONSUMER, MANUAL_GROUP_CONSUMER, EXTERNAL_NATIVE }
    public record Actor(String id, Role role, String group, boolean cooperative, int maxInflight, String transactionalId, String inputTopic, int compression, String instanceId, int sessionTimeoutMillis, int heartbeatMillis, Optional<ProducerProfile> producerProfile, int metadataMinAgeMillis, int transactionTimeoutMillis, int idempotentDeliveryMillis, boolean retryFirstReadEof, int metadataMaxAgeMillis) {
        public Actor(String id,Role role,String group,boolean cooperative,int maxInflight,String transactionalId,String inputTopic,int compression,String instanceId,int sessionTimeoutMillis,int heartbeatMillis,Optional<ProducerProfile> producerProfile,int metadataMinAgeMillis,int transactionTimeoutMillis,int idempotentDeliveryMillis,boolean retryFirstReadEof) {this(id,role,group,cooperative,maxInflight,transactionalId,inputTopic,compression,instanceId,sessionTimeoutMillis,heartbeatMillis,producerProfile,metadataMinAgeMillis,transactionTimeoutMillis,idempotentDeliveryMillis,retryFirstReadEof,0);}
        public Actor withMetadataMaxAge(int millis){return new Actor(id,role,group,cooperative,maxInflight,transactionalId,inputTopic,compression,instanceId,sessionTimeoutMillis,heartbeatMillis,producerProfile,metadataMinAgeMillis,transactionTimeoutMillis,idempotentDeliveryMillis,retryFirstReadEof,millis);}
        public Actor(String id,Role role,String group,boolean cooperative,int maxInflight,String transactionalId,String inputTopic,int compression,String instanceId,int sessionTimeoutMillis,int heartbeatMillis,Optional<ProducerProfile> producerProfile,int metadataMinAgeMillis,int transactionTimeoutMillis) { this(id,role,group,cooperative,maxInflight,transactionalId,inputTopic,compression,instanceId,sessionTimeoutMillis,heartbeatMillis,producerProfile,metadataMinAgeMillis,transactionTimeoutMillis,0,false); }
        public Actor(String id,Role role,String group,boolean cooperative,int maxInflight,String transactionalId,String inputTopic,int compression,String instanceId,int sessionTimeoutMillis,int heartbeatMillis,Optional<ProducerProfile> producerProfile,int metadataMinAgeMillis) { this(id,role,group,cooperative,maxInflight,transactionalId,inputTopic,compression,instanceId,sessionTimeoutMillis,heartbeatMillis,producerProfile,metadataMinAgeMillis,0); }
        public Actor(String id,Role role,String group,boolean cooperative,int maxInflight,String transactionalId,String inputTopic,int compression,String instanceId,int sessionTimeoutMillis,int heartbeatMillis,Optional<ProducerProfile> producerProfile) { this(id,role,group,cooperative,maxInflight,transactionalId,inputTopic,compression,instanceId,sessionTimeoutMillis,heartbeatMillis,producerProfile,0); }
        public Actor(String id,Role role,String group,boolean cooperative,int maxInflight,String transactionalId,String inputTopic,int compression,String instanceId,int sessionTimeoutMillis,int heartbeatMillis) { this(id,role,group,cooperative,maxInflight,transactionalId,inputTopic,compression,instanceId,sessionTimeoutMillis,heartbeatMillis,Optional.empty()); }
        public Actor(String id,Role role,String group,boolean cooperative,int maxInflight,String transactionalId,String inputTopic,int compression) { this(id,role,group,cooperative,maxInflight,transactionalId,inputTopic,compression,"",0,0); }
        public Actor {
            name(id); Objects.requireNonNull(role); Objects.requireNonNull(group);
            Objects.requireNonNull(transactionalId); Objects.requireNonNull(inputTopic); Objects.requireNonNull(instanceId); Objects.requireNonNull(producerProfile);
            if(metadataMaxAgeMillis<0 || metadataMaxAgeMillis>120000 || metadataMaxAgeMillis!=0 && (metadataMaxAgeMillis<metadataMinAgeMillis || role!=Role.PRODUCER && role!=Role.IDEMPOTENT_PRODUCER))throw new IllegalArgumentException("invalid native producer metadata maximum age");
            if(idempotentDeliveryMillis<0 || idempotentDeliveryMillis>120000 || (idempotentDeliveryMillis!=0 || retryFirstReadEof) && role!=Role.IDEMPOTENT_PRODUCER)throw new IllegalArgumentException("invalid idempotent recovery profile");
            if(transactionTimeoutMillis<0 || transactionTimeoutMillis>120000 || transactionTimeoutMillis!=0 && role!=Role.TRANSACTIONAL_PRODUCER) throw new IllegalArgumentException("invalid native transaction timeout");
            if(metadataMinAgeMillis<0 || metadataMinAgeMillis>120000 || metadataMinAgeMillis!=0 && role!=Role.PRODUCER && role!=Role.IDEMPOTENT_PRODUCER) throw new IllegalArgumentException("invalid producer metadata minimum age");
            if(producerProfile.isPresent() && role!=Role.PRODUCER) throw new IllegalArgumentException("delivery profile requires non-idempotent producer");
            // Consumer timing (session, heartbeat) and static membership (instance id) are independent: timing alone is a dynamic member's
            // profile, while a static member must still state its timing. Session and heartbeat are stated together.
            if(!instanceId.isEmpty() || sessionTimeoutMillis!=0 || heartbeatMillis!=0) {
                if(role!=Role.CONSUMER || !instanceId.isEmpty() && instanceId.isBlank() || sessionTimeoutMillis<1000 || sessionTimeoutMillis>120000 || heartbeatMillis<1 || heartbeatMillis>=sessionTimeoutMillis) throw new IllegalArgumentException("invalid consumer timing or static member profile");
            }
            boolean valid = switch(role) {
                case PRODUCER, IDEMPOTENT_PRODUCER -> group.isEmpty() && !cooperative && maxInflight >= 1 && maxInflight <= 5 && transactionalId.isEmpty();
                case CONSUMER -> !group.isBlank() && maxInflight == 0 && transactionalId.isEmpty();
                case MANUAL_GROUP_CONSUMER -> !group.isBlank() && !cooperative && maxInflight == 0 && transactionalId.isEmpty();
                case CLASSIC_GROUP_WIRE -> !group.isBlank() && !cooperative && maxInflight == 0 && transactionalId.isEmpty();
                case WIRE, DIRECT_CONSUMER, SUBSCRIBED_CONSUMER, EXTERNAL_NATIVE -> group.isEmpty() && !cooperative && maxInflight == 0 && transactionalId.isEmpty();
                case TRANSACTIONAL_PRODUCER -> group.isEmpty() && !cooperative && maxInflight>=0 && maxInflight<=5 && !transactionalId.isBlank();
                case CLASSIC_TRANSACTION_WIRE -> group.isEmpty() && !cooperative && maxInflight == 0 && !transactionalId.isBlank();
                case GROUP_TRANSACTION -> !group.isBlank() && !cooperative && maxInflight==0 && !transactionalId.isBlank() && !inputTopic.isBlank();
            };
            if (!valid || (role==Role.GROUP_TRANSACTION)!=!inputTopic.isEmpty() || compression<0 || compression>4 || compression!=0 && role!=Role.IDEMPOTENT_PRODUCER) throw new IllegalArgumentException("invalid actor settings: " + id);
        }
        public Actor(String id,Role role,String group,boolean cooperative,int maxInflight,String transactionalId,String inputTopic) { this(id,role,group,cooperative,maxInflight,transactionalId,inputTopic,0); }
        public Actor(String id,Role role,String group,boolean cooperative,int maxInflight,String transactionalId) { this(id,role,group,cooperative,maxInflight,transactionalId,""); }
        public static Actor groupTransaction(String id,String group,String transactionalId,String inputTopic) { return new Actor(id,Role.GROUP_TRANSACTION,group,false,0,transactionalId,inputTopic); }
        public Actor(String id, Role role, String group, boolean cooperative, int maxInflight) {
            this(id,role,group,cooperative,maxInflight,"");
        }
        public static Actor transactionalProducer(String id, String transactionalId) {
            return new Actor(id,Role.TRANSACTIONAL_PRODUCER,"",false,0,transactionalId);
        }
        public static Actor timedTransactionalProducer(String id,String txn,int timeoutMillis) {
            timeout(timeoutMillis);
            return new Actor(id,Role.TRANSACTIONAL_PRODUCER,"",false,0,txn,"",0,"",0,0,Optional.empty(),0,timeoutMillis);
        }
        public static Actor producer(String id, int maxInflight) { return new Actor(id,Role.PRODUCER,"",false,maxInflight); }
        public static Actor profiledProducer(String id,ProducerProfile profile) { return new Actor(id,Role.PRODUCER,"",false,1,"","",0,"",0,0,Optional.of(profile)); }
        public static Actor recoveringProducer(String id,int deliveryMillis,int metadataMinAgeMillis,boolean retryFirstReadEof){return new Actor(id,Role.IDEMPOTENT_PRODUCER,"",false,1,"","",0,"",0,0,Optional.empty(),metadataMinAgeMillis,0,deliveryMillis,retryFirstReadEof);}
        public static Actor idempotentProducer(String id) { return new Actor(id,Role.IDEMPOTENT_PRODUCER,"",false,1); }
        public static Actor classicTransactionWire(String id,String transactionalId) { return new Actor(id,Role.CLASSIC_TRANSACTION_WIRE,"",false,0,transactionalId); }
        public static Actor classicGroupWire(String id,String group) { return new Actor(id,Role.CLASSIC_GROUP_WIRE,group,false,0); }
        public static Actor directConsumer(String id) { return new Actor(id,Role.DIRECT_CONSUMER,"",false,0); }
        public static Actor manualGroupConsumer(String id,String group) { return new Actor(id,Role.MANUAL_GROUP_CONSUMER,group,false,0); }
        public static Actor subscribedConsumer(String id) { return new Actor(id,Role.SUBSCRIBED_CONSUMER,"",false,0); }
        public static Actor external(String id) { return new Actor(id,Role.EXTERNAL_NATIVE,"",false,0); }
        public static Actor wire(String id) { return new Actor(id,Role.WIRE,"",false,0); }
        /** A dynamic group member that states its own session and heartbeat timing (no instance id). */
        public static Actor timedConsumer(String id,String group,int sessionTimeoutMillis,int heartbeatMillis) { return new Actor(id,Role.CONSUMER,group,false,0,"","",0,"",sessionTimeoutMillis,heartbeatMillis); }
        public static Actor staticConsumer(String id,String group,String instanceId,int sessionTimeoutMillis,int heartbeatMillis) { return new Actor(id,Role.CONSUMER,group,false,0,"","",0,instanceId,sessionTimeoutMillis,heartbeatMillis); }
        public static Actor consumer(String id, String group, boolean cooperative) { return new Actor(id,Role.CONSUMER,group,cooperative,0); }
    }
    /** Explicit native delivery settings, not an application operation deadline. */
    public record ProducerProfile(int deliveryMillis,int requestMillis,int overheadMillis,int recordRetries) {
        public ProducerProfile { timeout(deliveryMillis); timeout(requestMillis); timeout(overheadMillis); if(recordRetries<1 || recordRetries>10000) throw new IllegalArgumentException("invalid record retries"); }
    }
    public sealed interface Partition permits Fixed, Bound {}
    public record Fixed(int partition) implements Partition { public Fixed { if (partition < 0) throw new IllegalArgumentException("negative partition"); } }
    public record Bound(String name) implements Partition { public Bound { ActorWorkload.name(name); } }
    /** A UTF-8 value and nullable UTF-8 Kafka key (empty is a present key). */
    public record Record(Partition partition, String value, String key) {
        public Record(Partition partition,String value) { this(partition,value,null); }
        public Record { Objects.requireNonNull(partition); Objects.requireNonNull(value); }
    }
    /** An earlier action of the same plan that an action refers to, and the kind it must be (resolved when the plan is built). */
    public record Reference(ActionRef ref,Class<? extends Action> kind){public Reference{Objects.requireNonNull(ref);Objects.requireNonNull(kind);}}
    public sealed interface Action permits Open, Close, Metadata, Produce, QueueProduce, AwaitAcks, NoAcks, AwaitAssignment, BindPartition, AwaitValues, CheckRevocations, Readback, Checkpoint, BeginTransaction, EndTransaction, NoCommittedRecords, WireConnect, WireProduce, GroupExchange, ProduceAttempt, FailedCommit, AbandonTransaction, ReadValuesWindow, TransactionExchange, SeedRecord, ProcessOne, FinalizedFeature, WirePartitionRead, OpenDirectConsumer, PollRecords, WireListOffset, WireInitProducerId, EstablishRouting, CreateTopics, TopicAdmin, CommitConsumed, StartPollWindow, JoinPollWindow, PollNative, OpenGroupConsumer, CommitRecord, NativeListOffset, WireMetadata, AwaitDirectFetch, ObserveProducerIdentity, StageTransactionalOffset, StableOffsetFetch, ReadTopics, LookupCoordinator, InitAtCoordinator, BindGroupCoordinator, BatchOffsetFetch, OpenDiscovery, AwaitDiscovery, WaitInterval, SetFetchPaused, OpenSubscription, PollTopicRecords, CaptureLeaderEpoch, EpochEndOffset, CheckConsumerErrors, WireBatchProduce, WireThrottleProbe, NativeTimedProduce, OpenAbandonablePoll, ResetAbandonablePoll, ResolveTransaction, SettleTransaction, RecoverTransaction, WireAcksProduce, OpenKeyedProducer, ProduceKeyed, PollProduced, MetadataPipeline, ExternalOpen, ExternalSend, ExternalFinish, ProbeApiVersions, ControllerExchange, MemberRequest, AwaitMemberRequest, OpenRawProducer, StartRawProduce, AwaitRawProduce, CheckRawConnection, OffsetRequest, StartTransactionInit, AwaitTransactionInit, ProbeSupersededTransaction, ShareCoordinatorLookup, ScopedTopicExchange, ProtocolProbePair, PartitionedOffsetCommit, PartitionedOffsetFetch { default List<Reference> references(){return List.of();} }
    /** A retained all-topics Metadata v12 probe, or a native controller-routed CreateTopics operation.
     * Create retries use distinct topic names, never replay an uncertain creation. */
    public record ControllerExchange(String actor,boolean create,int broker,String topicPrefix,int attempts,boolean refresh,int timeoutMillis) implements Action {
        public ControllerExchange {name(actor);timeout(timeoutMillis);Objects.requireNonNull(topicPrefix);
            if(broker<0 || create && (!topicPrefix.matches("[A-Za-z][A-Za-z0-9_-]{0,100}") || attempts<1 || attempts>64 || !refresh && attempts!=1) || !create && (!topicPrefix.isEmpty() || attempts!=0 || refresh))throw new IllegalArgumentException("invalid controller exchange");}
    }
    public enum ResetPolicy { EARLIEST, LATEST, NONE }
    /** Initial positions are absolute offsets or the Kafka earliest (-2)/latest (-1) sentinels. */
    public record DirectPartition(int partition,long offset) {
        public DirectPartition { if(partition<0 || offset< -2) throw new IllegalArgumentException("invalid direct partition position"); }
    }
    public record OpenDirectConsumer(String actor,List<DirectPartition> partitions,ResetPolicy reset,int maxPartitionBytes,int metadataMinAgeMillis,int metadataMaxAgeMillis) implements Action {
        public OpenDirectConsumer(String actor,List<DirectPartition> partitions,ResetPolicy reset,int maxPartitionBytes,int metadataMinAgeMillis){this(actor,partitions,reset,maxPartitionBytes,metadataMinAgeMillis,0);}
        public OpenDirectConsumer(String actor,List<DirectPartition> partitions,ResetPolicy reset,int maxPartitionBytes){this(actor,partitions,reset,maxPartitionBytes,0);}
        public OpenDirectConsumer {
            name(actor); partitions=nonempty(partitions); Objects.requireNonNull(reset);
            if(partitions.stream().map(DirectPartition::partition).distinct().count()!=partitions.size() || maxPartitionBytes<0 || metadataMinAgeMillis<0 || metadataMinAgeMillis>120000 || metadataMaxAgeMillis<0 || metadataMaxAgeMillis>120000 || metadataMaxAgeMillis!=0 && metadataMaxAgeMillis<metadataMinAgeMillis) throw new IllegalArgumentException("invalid direct consumer profile");
        }
    }
    /** Exact per-partition order and offsets in one bounded native poll interval. No fresh client or seek. */
    public record OffsetValue(int partition,long offset,String value) {
        public OffsetValue { if(partition<0 || offset<0) throw new IllegalArgumentException("invalid observed offset"); Objects.requireNonNull(value); }
    }
    public record OpenGroupConsumer(String actor,ResetPolicy reset,int metadataMinAgeMillis,int metadataMaxAgeMillis) implements Action {
        public OpenGroupConsumer(String actor,ResetPolicy reset){this(actor,reset,0,0);}
        public OpenGroupConsumer { name(actor); Objects.requireNonNull(reset);metadataAges(metadataMinAgeMillis,metadataMaxAgeMillis); }
    }
    private static void metadataAges(int min,int max){if(min<0 || max<0 || min>120000 || max>120000 || max!=0 && max<min)throw new IllegalArgumentException("invalid Metadata ages");}
    /** Native key partitioner, not the manual partitioner used by ordinary Produce. */
    public record OpenKeyedProducer(String actor,int metadataMinAgeMillis,int metadataMaxAgeMillis) implements Action {
        public OpenKeyedProducer {name(actor);metadataAges(metadataMinAgeMillis,metadataMaxAgeMillis);}
    }
    public record KeyedRecord(String key,String value){public KeyedRecord{if(key.isEmpty() || value.isEmpty())throw new IllegalArgumentException("empty keyed record");}}
    /** Complete declared batches in order until required destinations have acknowledged. Never replay a failed send. */
    public record ProduceKeyed(String actor,List<KeyedRecord> records,int batchSize,int partitionLimit,List<Integer> requiredPartitions,int timeoutMillis) implements Action {
        public ProduceKeyed {name(actor);timeout(timeoutMillis);records=nonempty(records);requiredPartitions=List.copyOf(requiredPartitions);
            if(batchSize<1 || records.size()>256 || records.size()%batchSize!=0 || partitionLimit<1 || partitionLimit>256 || requiredPartitions.size()!=new HashSet<>(requiredPartitions).size() || requiredPartitions.stream().anyMatch(p->p<0 || p>=partitionLimit) || records.stream().map(KeyedRecord::value).distinct().count()!=records.size() || requiredPartitions.isEmpty() && batchSize!=records.size())throw new IllegalArgumentException("invalid keyed batch");}
    }
    /** Exact partition/offset/value deliveries of a preceding keyed batch on the same live group client. */
    public record PollProduced(String actor,String producer,ActionRef produce,int timeoutMillis) implements Action {
        @Override public List<Reference> references(){return List.of(new Reference(produce,ProduceKeyed.class));}
        public PollProduced {name(actor);name(producer);timeout(timeoutMillis);Objects.requireNonNull(produce);if(actor.equals(producer))throw new IllegalArgumentException("invalid produced-record reference");}
    }
    /** Commit the actual consumed record at this offset, not the last record in a fetched batch. */
    public record NativeListOffset(String actor,int partition,long timestamp,long expectedOffset,int timeoutMillis) implements Action {
        public NativeListOffset { name(actor);timeout(timeoutMillis);if(partition<0 || timestamp!= -2 && timestamp!= -1 || expectedOffset<0)throw new IllegalArgumentException("invalid native ListOffsets"); }
    }
    public record CommitRecord(String actor,int partition,long offset,int timeoutMillis) implements Action { public CommitRecord { name(actor); timeout(timeoutMillis); if(partition<0 || offset<0 || offset==Long.MAX_VALUE) throw new IllegalArgumentException("invalid commit record"); } }
    public enum PollErrors { STRICT, DATA_LOSS_ONLY, ANY }
    public record PollRecords(String actor,List<OffsetValue> records,int expectedError,int timeoutMillis,boolean allowTrailing,boolean unorderedValues,PollErrors errorPolicy,boolean positionsOnly) implements Action {
        public PollRecords(String actor,List<OffsetValue> records,int expectedError,int timeoutMillis,boolean allowTrailing,boolean unorderedValues,PollErrors errorPolicy){this(actor,records,expectedError,timeoutMillis,allowTrailing,unorderedValues,errorPolicy,false);}
        public PollRecords(String actor,List<OffsetValue> records,int expectedError,int timeoutMillis,boolean allowTrailing,boolean unorderedValues){this(actor,records,expectedError,timeoutMillis,allowTrailing,unorderedValues,PollErrors.STRICT);}
        public PollRecords(String actor,List<OffsetValue> records,int expectedError,int timeoutMillis,boolean allowTrailing) {this(actor,records,expectedError,timeoutMillis,allowTrailing,false);}
        public PollRecords(String actor,List<OffsetValue> records,int expectedError,int timeoutMillis) { this(actor,records,expectedError,timeoutMillis,false); }
        public PollRecords {
            name(actor); records=List.copyOf(records); timeout(timeoutMillis);Objects.requireNonNull(errorPolicy);if(errorPolicy!=PollErrors.STRICT && expectedError!=0)throw new IllegalArgumentException("tolerated poll errors require a record expectation");
            if(expectedError<0 || expectedError>Short.MAX_VALUE || (expectedError==0)==records.isEmpty() || allowTrailing && expectedError!=0) throw new IllegalArgumentException("poll must expect records or one Kafka error");
            if(positionsOnly && (expectedError!=0 || allowTrailing || unorderedValues || errorPolicy!=PollErrors.STRICT || records.stream().anyMatch(r->!r.value().isEmpty())))throw new IllegalArgumentException("positions-only poll requires exact positions and no value expectation");
            if(unorderedValues && (expectedError!=0 || allowTrailing || records.stream().map(OffsetValue::partition).distinct().count()!=1 || records.stream().map(OffsetValue::value).distinct().count()!=records.size() || !contiguous(records)))throw new IllegalArgumentException("unordered values require one partition, unique values and contiguous offsets from zero");
            Map<Integer,Long> previous=new HashMap<>();
            for(var r:records) { Long p=previous.put(r.partition(),r.offset()); if(p!=null && p>=r.offset()) throw new IllegalArgumentException("expected offsets must increase per partition"); }
        }
    }
    private static boolean contiguous(List<OffsetValue> records){for(int i=0;i<records.size();i++)if(records.get(i).offset()!=i)return false;return true;}
    public record LookupCoordinator(String actor,CoordinatorKind kind,int version,List<CoordinatorKey> keys,boolean retryRetriable,int timeoutMillis) implements Action {
        public LookupCoordinator {
            name(actor);Objects.requireNonNull(kind);timeout(timeoutMillis);keys=nonempty(keys);
            if(version!=3 && version!=4 || version==3 && keys.size()!=1 || keys.size()>64 || keys.stream().map(CoordinatorKey::key).distinct().count()!=keys.size() || retryRetriable && (version!=3 || keys.get(0).expectedError()!=0))throw new IllegalArgumentException("invalid coordinator lookup");
        }
    }
    private static List<PartitionOffsetResult> distinct(List<PartitionOffsetResult> checks) {
        checks=List.copyOf(checks);
        if(checks.isEmpty() || checks.size()>64 || checks.stream().map(PartitionOffsetResult::partition).distinct().count()!=checks.size()) throw new IllegalArgumentException("partition offsets must be nonempty and distinct");
        return checks;
    }
    /** One memberless OffsetCommit naming several partitions of the plan topic, on an already-bound classic group connection; each partition's answer is its own. */
    public record PartitionedOffsetCommit(String actor,List<PartitionOffsetResult> checks,int timeoutMillis) implements Action {
        public PartitionedOffsetCommit { name(actor); timeout(timeoutMillis); checks=distinct(checks); if(checks.stream().anyMatch(PartitionOffsetResult::absent)) throw new IllegalArgumentException("cannot commit an absent offset"); }
    }
    /** One OffsetFetch naming several partitions of the plan topic, on an already-bound classic group connection; a partition with no commit answers absent. */
    public record PartitionedOffsetFetch(String actor,List<PartitionOffsetResult> checks,int timeoutMillis) implements Action {
        public PartitionedOffsetFetch { name(actor); timeout(timeoutMillis); checks=distinct(checks); }
    }
    /** Bind a classic group actor to a prior successful lookup for its own group. */
    /** Ordered result of an OffsetFetch v8 group; a successful group has one successful partition offset. */
    /** One exact batch on an already-bound classic group connection, without rediscovery or retry. */
    public record BatchOffsetFetch(String actor,int partition,List<GroupOffsetResult> groups,int timeoutMillis) implements Action {
        public BatchOffsetFetch {name(actor);timeout(timeoutMillis);groups=List.copyOf(groups);if(partition<0 || groups.isEmpty() || groups.size()>64 || groups.stream().map(GroupOffsetResult::group).distinct().count()!=groups.size())throw new IllegalArgumentException("invalid batch offset fetch");}
    }
    public record BindGroupCoordinator(String actor,String lookupActor,ActionRef lookup,int timeoutMillis) implements Action {
        @Override public List<Reference> references(){return List.of(new Reference(lookup,LookupCoordinator.class));}
        public BindGroupCoordinator {name(actor);name(lookupActor);timeout(timeoutMillis);Objects.requireNonNull(lookup);if(actor.equals(lookupActor))throw new IllegalArgumentException("invalid group coordinator binding");}
    }
    /** Exact InitProducerID v1. The other route is only unambiguous in a two-broker directory. */
    public record InitAtCoordinator(String actor,ActionRef lookup,String key,CoordinatorRoute route,int expectedError,int timeoutMillis) implements Action {
        @Override public List<Reference> references(){return List.of(new Reference(lookup,LookupCoordinator.class));}
        public InitAtCoordinator {
            name(actor);Objects.requireNonNull(route);timeout(timeoutMillis);
            Objects.requireNonNull(lookup);if(key.isBlank() || expectedError<0 || expectedError>Short.MAX_VALUE)throw new IllegalArgumentException("invalid coordinator-bound InitProducerID");
        }
    }
    /** Exact ListOffsets success, with explicit earliest/latest timestamp and actual offset. */
    public record WireListOffset(String actor,int partition,int version,long timestamp,long expectedOffset,int timeoutMillis,TopicRef topic) implements Action {
        public WireListOffset(String actor,int partition,int version,long timestamp,long expectedOffset,int timeoutMillis){this(actor,partition,version,timestamp,expectedOffset,timeoutMillis,TopicRef.primary());}
        public WireListOffset {
            Objects.requireNonNull(topic); name(actor); timeout(timeoutMillis);
            if(partition<0 || !protocolVersion(version) || (timestamp!= -1 && timestamp!= -2) || expectedOffset<0) throw new IllegalArgumentException("invalid ListOffsets query");
        }
    }
    /** Native polling expectations for recovery and diagnostic attempts. A single-call attempt claims no delivery result. */
    public enum PollMode { ONE_CALL, NONEMPTY, CONTAINS_VALUE, EMPTY_CALL }
    public record PollNative(String actor,PollMode mode,String value,boolean tolerateErrors,int timeoutMillis) implements Action {
        public PollNative { name(actor); Objects.requireNonNull(mode); Objects.requireNonNull(value); timeout(timeoutMillis);
            if((mode==PollMode.CONTAINS_VALUE)!=!value.isEmpty() || (mode==PollMode.ONE_CALL || mode==PollMode.EMPTY_CALL) && !tolerateErrors) throw new IllegalArgumentException("invalid native poll expectation"); }
    }
    /** Commit the current native group consumer's own uncommitted offsets. */
    public record CommitConsumed(String actor,int timeoutMillis) implements Action { public CommitConsumed { name(actor); timeout(timeoutMillis); } }
    /** Start a single bounded native polling worker; join before close or another poll. */
    /** Open a subscribed native consumer and start exactly one outstanding poll with the declared broker wait. */
    public record OpenAbandonablePoll(String actor,int fetchMaxWaitMillis) implements Action { public OpenAbandonablePoll { name(actor);timeout(fetchMaxWaitMillis); } }
    /** Reset its actual client sockets while the poll is pending, close the consumer and join the poll. */
    public record ResetAbandonablePoll(String actor,int timeoutMillis) implements Action { public ResetAbandonablePoll { name(actor);timeout(timeoutMillis); } }
    public record StartPollWindow(String actor,int durationMillis) implements Action { public StartPollWindow { name(actor); timeout(durationMillis); } }
    public record JoinPollWindow(String actor) implements Action { public JoinPollWindow { name(actor); } }
    /** Explicit native discovery settings. Producer delivery/retry fields are unused for subscribers. */
    public record OpenDiscovery(String actor,boolean allowAutoCreation,OptionalInt unknownTopicRetries,int deliveryMillis,int metadataMinAgeMillis,int metadataMaxAgeMillis) implements Action {
        public OpenDiscovery {name(actor);Objects.requireNonNull(unknownTopicRetries);if(unknownTopicRetries.orElse(0)< -1 || unknownTopicRetries.orElse(0)>10000 || deliveryMillis<0 || deliveryMillis>120000 || metadataMinAgeMillis<0 || metadataMinAgeMillis>120000 || metadataMaxAgeMillis<0 || metadataMaxAgeMillis>120000 || metadataMaxAgeMillis!=0 && metadataMaxAgeMillis<metadataMinAgeMillis)throw new IllegalArgumentException("invalid discovery profile");}
    }
    /** Wait for this native client's own successful Metadata response read, optionally while its queued Produce is outstanding. */
    public record AwaitDiscovery(String actor,boolean requirePendingProduce,int timeoutMillis) implements Action {
        public AwaitDiscovery {name(actor);timeout(timeoutMillis);}
    }
    /** A bounded observation interval; actual negative evidence must be asserted separately. */
    /** Native ungrouped subscription to explicit named topics; the polling scope is not the primary topic. */
    public record OpenSubscription(String actor,List<String> topics,int metadataMinAgeMillis,int metadataMaxAgeMillis,int fetchMaxWaitMillis) implements Action {
        public OpenSubscription {name(actor);topics=List.copyOf(topics);if(topics.isEmpty() || topics.size()>16 || topics.stream().anyMatch(String::isBlank) || new HashSet<>(topics).size()!=topics.size() || metadataMinAgeMillis<0 || metadataMaxAgeMillis<1 || metadataMaxAgeMillis>120000 || metadataMinAgeMillis>metadataMaxAgeMillis || fetchMaxWaitMillis<1 || fetchMaxWaitMillis>120000)throw new IllegalArgumentException("invalid subscription profile");}
    }
    public record TopicOffsetValue(String topic,int partition,long offset,String value) {
        public TopicOffsetValue {Objects.requireNonNull(value);if(topic.isBlank() || partition<0 || offset<0)throw new IllegalArgumentException("invalid topic record position");}
    }
    /** Exact records across a native subscription, ordered per topic-partition; errors are retained even when allowed. */
    public record PollTopicRecords(String actor,List<TopicOffsetValue> records,boolean tolerateErrors,int timeoutMillis) implements Action {
        public PollTopicRecords {name(actor);timeout(timeoutMillis);records=List.copyOf(records);if(records.isEmpty() || records.size()>4096)throw new IllegalArgumentException("invalid topic poll size");var previous=new HashMap<studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition,Long>();for(var r:records){Long offset=previous.put(new studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition(r.topic(),r.partition()),r.offset());if(offset!=null && offset>=r.offset())throw new IllegalArgumentException("topic poll offsets must increase per partition");}}
    }
    /** Toggle native fetch pausing on an open subscription; no claim of broker-side forgetting until witnessed. */
    public record SetFetchPaused(String actor,List<Integer> partitions,boolean paused) implements Action {
        public SetFetchPaused {name(actor);partitions=List.copyOf(partitions);if(partitions.isEmpty() || partitions.size()>256 || partitions.stream().anyMatch(p->p<0) || new HashSet<>(partitions).size()!=partitions.size())throw new IllegalArgumentException("invalid pause partition set");}
    }
    public record WaitInterval(int durationMillis) implements Action {public WaitInterval {timeout(durationMillis);}}
    public enum PipelineMode { SEND, QUIET, DRAIN }
    /** Exact v12 Metadata requests on one retained connection. No automatic retries or correlation repair. */
    public record MetadataPipeline(String actor,PipelineMode mode,List<String> topics,int timeoutMillis) implements Action {
        public MetadataPipeline {name(actor);timeout(timeoutMillis);Objects.requireNonNull(mode);topics=List.copyOf(topics);if(topics.isEmpty() || topics.size()>64 || topics.stream().anyMatch(String::isBlank) || new HashSet<>(topics).size()!=topics.size())throw new IllegalArgumentException("invalid Metadata pipeline topics");}
    }
    public enum ExternalRole { PRODUCER, CONSUMER }
    /** A named external runtime profile is selected by the definition, not by the adapter or a recipe ID.
     * Consumer count is exact; a producer accepts ordered input and is joined at Finish. */
    public record ExternalOpen(String actor,String runtime,ExternalRole role,int readCount,int timeoutMillis) implements Action {
        public ExternalOpen {name(actor);Objects.requireNonNull(role);timeout(timeoutMillis);if(runtime==null || !runtime.matches("[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}") || (role==ExternalRole.PRODUCER?readCount!=0:readCount<1 || readCount>256))throw new IllegalArgumentException("invalid external native open");}
    }
    /** Submit ordered records to the existing producer; submission alone is not an acknowledgment. */
    public record ExternalSend(String actor,List<String> values,int timeoutMillis,boolean requireAcknowledgments) implements Action {
        public ExternalSend(String actor,List<String> values,int timeoutMillis){this(actor,values,timeoutMillis,false);}
        public ExternalSend {name(actor);timeout(timeoutMillis);values=externalValues(values);if(values.isEmpty())throw new IllegalArgumentException("empty external send");}
    }
    /** Close input and join the producer, or join the consumer and check exact ordered readback. */
    public record ExternalFinish(String actor,List<String> values,int timeoutMillis) implements Action {
        public ExternalFinish {name(actor);timeout(timeoutMillis);values=externalValues(values);}
    }
    private static List<String> externalValues(List<String> values){values=List.copyOf(values);if(values.size()>256 || values.stream().anyMatch(v->!v.matches("[A-Za-z0-9_.:-]{1,256}")))throw new IllegalArgumentException("external text records require bounded single tokens");return values;}
    public record ProbeApiVersions(String actor,List<Integer> apis,int timeoutMillis) implements Action {
        public ProbeApiVersions {name(actor);timeout(timeoutMillis);apis=List.copyOf(apis);if(apis.isEmpty() || apis.size()>64 || apis.stream().anyMatch(k->k<0 || k>Short.MAX_VALUE) || new HashSet<>(apis).size()!=apis.size())throw new IllegalArgumentException("invalid ApiVersions probe");}
    }
    /** A classic member request with explicit, independently selected connection, member and generation sources.
     * A started request owns its connection until its ordinal is joined. The caller may use other actors meanwhile. */
    public enum MemberOperation { JOIN, HEARTBEAT, LEAVE }
    public record MemberRequest(String actor,MemberOperation operation,String memberActor,String generationActor,int expectedError,boolean outstanding,int timeoutMillis) implements Action {
        public MemberRequest {name(actor);name(memberActor);Objects.requireNonNull(operation);Objects.requireNonNull(generationActor);timeout(timeoutMillis);
            if(operation==MemberOperation.HEARTBEAT)name(generationActor);else if(!generationActor.isEmpty())throw new IllegalArgumentException("generation only belongs to Heartbeat");
            if(expectedError<0 || expectedError>Short.MAX_VALUE || operation==MemberOperation.JOIN && expectedError==0 && !actor.equals(memberActor))throw new IllegalArgumentException("invalid member request expectation");
        }
    }
    public enum OffsetMode { START_COMMIT, DEPART, COMMIT, FETCH }
    /** Exact memberless v3 commit/fetch on a retained coordinator socket. DEPART closes and joins the selected outstanding commit. */
    public record OffsetRequest(String actor,String group,OffsetMode mode,OptionalLong offset,int error,Optional<ActionRef> start,int timeoutMillis) implements Action {
        @Override public List<Reference> references(){return start.map(r->List.of(new Reference(r,OffsetRequest.class))).orElse(List.of());}
        public OffsetRequest {name(actor);if(group.isBlank())throw new IllegalArgumentException("group required");Objects.requireNonNull(mode);Objects.requireNonNull(offset);Objects.requireNonNull(start);timeout(timeoutMillis);
            if(error<0 || error>Short.MAX_VALUE || (mode==OffsetMode.DEPART)!=start.isPresent() || (mode!=OffsetMode.DEPART)!=offset.isPresent() || offset.orElse(0)<(mode==OffsetMode.FETCH?-1:0) || mode!=OffsetMode.COMMIT && error!=0)throw new IllegalArgumentException("invalid offset request");}
    }
    public record AwaitMemberRequest(String actor,ActionRef start) implements Action {public AwaitMemberRequest {name(actor);Objects.requireNonNull(start);}
        @Override public List<Reference> references(){return List.of(new Reference(start,MemberRequest.class));}}
    /** Native non-idempotent producer with an explicit name-addressed protocol ceiling. */
    public record OpenRawProducer(String actor) implements Action {public OpenRawProducer {name(actor);}}
    /** Native raw request, not ProduceSync; no success is permitted after an ambiguous disconnect. */
    public record StartRawProduce(String actor,int partition,String value,int requestMillis,int timeoutMillis) implements Action {
        public StartRawProduce {name(actor);Objects.requireNonNull(value);timeout(requestMillis);timeout(timeoutMillis);if(partition<0 || value.isEmpty() || requestMillis>=timeoutMillis)throw new IllegalArgumentException("invalid raw Produce");}
    }
    public record AwaitRawProduce(String actor,ActionRef start,int responseError,int disconnectWitnessMillis) implements Action {
        @Override public List<Reference> references(){return List.of(new Reference(start,StartRawProduce.class));}
        public AwaitRawProduce {name(actor);timeout(disconnectWitnessMillis);Objects.requireNonNull(start);if(responseError<=0 || responseError>Short.MAX_VALUE)throw new IllegalArgumentException("invalid raw outcome expectation");}
    }
    /** Verify the response branch did not also close the client connection during the recovery interval. */
    public record CheckRawConnection(String actor,ActionRef start) implements Action {public CheckRawConnection {name(actor);Objects.requireNonNull(start);}
        @Override public List<Reference> references(){return List.of(new Reference(start,StartRawProduce.class));}}
    public record Open(String actor) implements Action {}
    public record Close(String actor) implements Action {}
    /** Exact, non-transactional InitProducerId on the selected system's bootstrap listener. */
    /** Establish real transaction and memberless group routing via native Kafka requests. */
    public record EstablishRouting(String actor,String group,String transactionalId,int timeoutMillis) implements Action {
        public EstablishRouting { name(actor); if(group.isBlank() || transactionalId.isBlank()) throw new IllegalArgumentException("routing keys required"); timeout(timeoutMillis); }
    }
    public record TopicCreation(String topic,int partitions,int expectedError) {
        public TopicCreation { if(topic.isBlank() || partitions<0 || expectedError<0 || expectedError>Short.MAX_VALUE) throw new IllegalArgumentException("invalid topic creation"); }
    }
    /** One native multi-resource request, never split into per-topic operations. */
    public record CreateTopics(String actor,List<TopicCreation> topics,boolean validateOnly,int timeoutMillis) implements Action {
        public CreateTopics { name(actor); topics=nonempty(topics); timeout(timeoutMillis); if(topics.size()>32 || topics.stream().map(TopicCreation::topic).distinct().count()!=topics.size()) throw new IllegalArgumentException("duplicate or excessive topic creation resources"); }
    }
    public enum TopicAdminKind { DELETE, EXPAND, SET_CONFIG, CREATE, DESCRIBE_CONFIG }
    public enum AdminRoute { NATIVE, CONTROLLER, DIRECT_CONTROLLER }
    public record TopicAdminResource(String topic, int partitions, String configKey, String configValue, int expectedError) {
        public TopicAdminResource { if(topic.isBlank() || partitions<0 || expectedError<0 || expectedError>Short.MAX_VALUE) throw new IllegalArgumentException("invalid topic administration resource"); Objects.requireNonNull(configKey); Objects.requireNonNull(configValue); }
    }
    /** One multi-resource administration exchange. Native routing uses the retained native client;
     * exact routing uses a retained socket to the independently discovered controller. DIRECT_CONTROLLER
     * is an explicit control exchange bypassing the consumer target, never a fallback. */
    public record TopicAdmin(String actor,TopicAdminKind kind,List<TopicAdminResource> resources,int timeoutMillis,boolean validateOnly,AdminRoute route,OptionalInt version) implements Action {
        public TopicAdmin(String actor,TopicAdminKind kind,List<TopicAdminResource> resources,int timeoutMillis){this(actor,kind,resources,timeoutMillis,false,AdminRoute.NATIVE,OptionalInt.empty());}
        public TopicAdmin { name(actor); Objects.requireNonNull(kind); Objects.requireNonNull(route); Objects.requireNonNull(version); resources=nonempty(resources); timeout(timeoutMillis);
            if((route==AdminRoute.NATIVE)!=version.isEmpty() || version.isPresent() && version.getAsInt()!=switch(kind){case CREATE->7;case DELETE->6;case EXPAND->3;case SET_CONFIG->1;case DESCRIBE_CONFIG->4;})throw new IllegalArgumentException("unsupported exact admin version or route");
            if(validateOnly && (kind==TopicAdminKind.DELETE || kind==TopicAdminKind.DESCRIBE_CONFIG))throw new IllegalArgumentException("operation does not support validateOnly");
            if(resources.size()>32 || resources.stream().map(TopicAdminResource::topic).distinct().count()!=resources.size()) throw new IllegalArgumentException("duplicate or excessive admin resources");
            for(var r:resources) if(switch(kind) {
                case DELETE -> r.partitions()!=0 || !r.configKey().isEmpty() || !r.configValue().isEmpty();
                case EXPAND -> r.partitions()<1 || !r.configKey().isEmpty() || !r.configValue().isEmpty();
                case SET_CONFIG -> r.partitions()!=0 || r.configKey().isBlank();
                case CREATE -> !r.configKey().isEmpty() || !r.configValue().isEmpty();
                case DESCRIBE_CONFIG -> r.partitions()!=0 || r.configKey().isBlank() || r.expectedError()!=0;
            }) throw new IllegalArgumentException("invalid resource for admin operation");
        }
    }
    public record WireInitProducerId(String actor, int version, int timeoutMillis) implements Action {
        public WireInitProducerId { name(actor); timeout(timeoutMillis); if (!protocolVersion(version)) throw new IllegalArgumentException("invalid InitProducerId version"); }
    }
    /** Wait for the direct actor’s first successful Fetch write. No records or non-cancellation errors may be discarded. */
    public record ObserveProducerIdentity(String actor,int timeoutMillis) implements Action { public ObserveProducerIdentity { name(actor); timeout(timeoutMillis); } }
    public record AwaitDirectFetch(String actor,int timeoutMillis) implements Action { public AwaitDirectFetch { name(actor); timeout(timeoutMillis); } }
    /** Exact named Metadata request with auto-creation disabled. All response partitions must be declared. */
    public record MetadataPartition(int partition,int error,OptionalInt leader,List<Integer> requiredReplicas,List<Integer> requiredOfflineReplicas) {
        public MetadataPartition {
            Objects.requireNonNull(leader); requiredReplicas=List.copyOf(requiredReplicas); requiredOfflineReplicas=List.copyOf(requiredOfflineReplicas);
            if(partition<0 || error<0 || error>Short.MAX_VALUE || leader.isPresent() && leader.getAsInt()< -1 || !brokerIds(requiredReplicas) || !brokerIds(requiredOfflineReplicas)) throw new IllegalArgumentException("invalid Metadata partition expectation");
        }
    }
    private static boolean brokerIds(List<Integer> ids) { return ids.size()<=256 && ids.stream().allMatch(i->i>=0) && ids.stream().distinct().count()==ids.size(); }
    /** A fresh exact Metadata v12 read. A later capture may await a declared delta from a preceding capture. */
    public record CaptureLeaderEpoch(String actor,int partition,Optional<ActionRef> prior,int increment,int timeoutMillis) implements Action {
        @Override public List<Reference> references(){return prior.map(r->List.of(new Reference(r,CaptureLeaderEpoch.class))).orElse(List.of());}
        public CaptureLeaderEpoch {name(actor);timeout(timeoutMillis);Objects.requireNonNull(prior);if(partition<0 || increment<0 || prior.isEmpty()==(increment!=0))throw new IllegalArgumentException("invalid epoch capture");}
    }
    /** Exact OffsetForLeaderEpoch v4 using actual captured epochs, on retained leader route and an independent direct route. */
    public record EpochEndOffset(String actor,int partition,ActionRef current,ActionRef requested,long expectedEndOffset,int timeoutMillis) implements Action {
        @Override public List<Reference> references(){return List.of(new Reference(current,CaptureLeaderEpoch.class),new Reference(requested,CaptureLeaderEpoch.class));}
        public EpochEndOffset {name(actor);timeout(timeoutMillis);Objects.requireNonNull(current);Objects.requireNonNull(requested);if(partition<0 || expectedEndOffset<0)throw new IllegalArgumentException("invalid epoch lookup");}
    }
    public record WireMetadata(String actor,String topic,int version,int expectedTopicError,List<MetadataPartition> partitions,List<Integer> absentBrokers,int timeoutMillis,boolean allowAutoCreation,boolean retryFreshTransport) implements Action {
        public WireMetadata(String actor,String topic,int version,int expectedTopicError,List<MetadataPartition> partitions,List<Integer> absentBrokers,int timeoutMillis,boolean allowAutoCreation){this(actor,topic,version,expectedTopicError,partitions,absentBrokers,timeoutMillis,allowAutoCreation,false);}
        public WireMetadata(String actor,String topic,int version,int expectedTopicError,List<MetadataPartition> partitions,List<Integer> absentBrokers,int timeoutMillis){this(actor,topic,version,expectedTopicError,partitions,absentBrokers,timeoutMillis,false);}
        public WireMetadata {
            name(actor); Objects.requireNonNull(topic); if(retryFreshTransport && allowAutoCreation)throw new IllegalArgumentException("cannot retry creating Metadata"); partitions=List.copyOf(partitions); absentBrokers=List.copyOf(absentBrokers); timeout(timeoutMillis);
            if(topic.isBlank() || !protocolVersion(version) || expectedTopicError<0 || expectedTopicError>Short.MAX_VALUE || partitions.size()>256 || partitions.stream().map(MetadataPartition::partition).distinct().count()!=partitions.size() || !brokerIds(absentBrokers) || version<5 && partitions.stream().anyMatch(p->!p.requiredOfflineReplicas().isEmpty())) throw new IllegalArgumentException("invalid exact Metadata operation");
        }
    }
    public record Metadata(String actor) implements Action {}
    public record Produce(String actor, List<Record> records, int timeoutMillis, TopicRef topic) implements Action {
        public Produce { Objects.requireNonNull(topic); records=nonempty(records); if(timeoutMillis!=0) timeout(timeoutMillis); }
        public Produce(String actor,List<Record> records,int timeoutMillis) { this(actor,records,timeoutMillis,TopicRef.primary()); }
        public Produce(String actor,List<Record> records) { this(actor,records,0,TopicRef.primary()); }
    }
    public record QueueProduce(String actor, List<Record> records) implements Action { public QueueProduce { records=nonempty(records); } }
    public record AwaitAcks(String actor, int timeoutMillis) implements Action { public AwaitAcks { timeout(timeoutMillis); } }
    /** Observe a required negative interval while a fault is held, not a synchronization sleep. */
    public record NoAcks(String actor, int durationMillis) implements Action { public NoAcks { timeout(durationMillis); } }
    public record Assignment(String actor, int count) { public Assignment { name(actor); if(count<1 || count>256) throw new IllegalArgumentException("invalid assignment count"); } }
    /** Named actors must form a disjoint complete ownership of these partitions. */
    public record AwaitAssignment(List<Assignment> assignments, List<Integer> partitions, int timeoutMillis) implements Action {
        public AwaitAssignment {
            assignments=nonempty(assignments); partitions=nonempty(partitions); timeout(timeoutMillis);
            if (assignments.stream().map(Assignment::actor).distinct().count()!=assignments.size()
                    || partitions.stream().anyMatch(p->p<0) || partitions.stream().distinct().count()!=partitions.size()
                    || assignments.stream().mapToInt(Assignment::count).sum()!=partitions.size()) throw new IllegalArgumentException("invalid assignment expectation");
        }
    }
    public record BindPartition(String actor, String name) implements Action { public BindPartition { ActorWorkload.name(name); } }
    public record AwaitValues(String actor, List<String> values, int timeoutMillis, boolean exact) implements Action {
        public AwaitValues { values=nonempty(values); timeout(timeoutMillis); }
        public AwaitValues(String actor,List<String> values,int timeoutMillis) { this(actor,values,timeoutMillis,false); }
    }
    /** Exact nonempty revocation callbacks in observation order; empty callbacks are ignored. */
    /** Check cumulative background poll errors at a declared action; optional expected code waits for a matching native error. */
    public record CheckConsumerErrors(String actor,OptionalInt expectedError,boolean nonRetriable,int timeoutMillis) implements Action {
        public CheckConsumerErrors {name(actor);Objects.requireNonNull(expectedError);timeout(timeoutMillis);if(expectedError.isPresent() && (expectedError.getAsInt()<1 || expectedError.getAsInt()>Short.MAX_VALUE) || expectedError.isEmpty() && nonRetriable)throw new IllegalArgumentException("invalid consumer error expectation");}
    }
    public record CheckRevocations(String actor, List<List<Partition>> events) implements Action {
        public CheckRevocations { events=events.stream().map(ActorWorkload::nonempty).toList(); }
    }
    /** A readback prefix is positional per partition: its offsets strictly increase within each partition. */
    private static void ascending(List<Catalogue.ExpectedRecord> records) {
        Map<Integer,Long> last=new HashMap<>();
        for(var record:records) {
            if(record.offset()<=last.getOrDefault(record.partition(),-1L)) throw new IllegalArgumentException("readback offsets must increase within a partition");
            last.put(record.partition(),record.offset());
        }
    }
    /** Fresh consumer's expected visible prefix at the declared isolation level. */
    public record Readback(studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation isolation, List<Catalogue.ExpectedRecord> records) implements Action {
        /** A plan's readback states its expected prefix ({@link ActorWorkload} refuses one that does not); only {@link ActionInputs} makes one with no expectation, the inputs a performer is given. */
        public Readback { Objects.requireNonNull(isolation,"isolation"); records=List.copyOf(records); if(!records.isEmpty()) ascending(records); }
        public Readback(List<Catalogue.ExpectedRecord> records) { this(studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_UNCOMMITTED,records); }
    }
    public record TopicRead(String topic,List<Catalogue.ExpectedRecord> records) {
        public TopicRead {
            if(topic.isBlank())throw new IllegalArgumentException("blank readback topic");
            records=nonempty(records);
            ascending(records);
        }
    }
    /** One native subscriber reads an exact per-partition prefix from every declared topic. */
    public record ReadTopics(studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation isolation,List<TopicRead> topics,int timeoutMillis) implements Action {
        public ReadTopics {
            Objects.requireNonNull(isolation);topics=nonempty(topics);timeout(timeoutMillis);
            if(topics.stream().map(TopicRead::topic).distinct().count()!=topics.size())throw new IllegalArgumentException("duplicate readback topic");
        }
    }
    /** Finish a native transaction, retaining the actual client verdict. A final Produce is optional;
     * a completed error prevents the commit attempt. Caller cancellation or deadline is never a verdict.
     * Session actors own their own abort; native producer actors have an explicit bounded abort policy. */
    public record ResolveTransaction(String actor,Optional<Record> lastRecord,int produceMillis,int produceRetryMillis,int commitMillis,boolean retryCommit,int abortMillis,boolean requireAbort) implements Action {
        public ResolveTransaction {name(actor);Objects.requireNonNull(lastRecord);timeout(commitMillis);
            if(lastRecord.isPresent()){timeout(produceMillis);if(!(lastRecord.get().partition() instanceof Fixed) || lastRecord.get().key()!=null)throw new IllegalArgumentException("resolution needs a fixed unkeyed final record");}
            else if(produceMillis!=0 || produceRetryMillis!=0)throw new IllegalArgumentException("unused final Produce policy");
            if(produceRetryMillis<0 || produceRetryMillis>120000 || abortMillis<0 || abortMillis>120000 || requireAbort && abortMillis==0)throw new IllegalArgumentException("invalid resolution budget");
        }
    }
    /** Conditional native abort, after any declared broker restoration. A committed result is a no-op. */
    public record SettleTransaction(String actor,ActionRef prior) implements Action {
        @Override public List<Reference> references(){return List.of(new Reference(prior,ResolveTransaction.class));}
        public SettleTransaction {name(actor);Objects.requireNonNull(prior);}
    }
    /** A fresh, declared actor reuses the original transaction ID only on the uncommitted branch.
     * A successful original transaction is explicitly skipped, never replayed. */
    public record RecoverTransaction(String actor,String priorActor,ActionRef prior,Optional<Record> record,String input,String output,int timeoutMillis) implements Action {
        @Override public List<Reference> references(){return List.of(new Reference(prior,ResolveTransaction.class));}
        public RecoverTransaction {name(actor);name(priorActor);timeout(timeoutMillis);Objects.requireNonNull(record);Objects.requireNonNull(input);Objects.requireNonNull(output);
            Objects.requireNonNull(prior);if(actor.equals(priorActor) || record.isPresent()==!input.isEmpty() || input.isEmpty()!=output.isEmpty() || record.isPresent() && (!(record.get().partition() instanceof Fixed) || record.get().key()!=null))throw new IllegalArgumentException("invalid conditional transaction recovery");
        }
    }
    public record BeginTransaction(String actor) implements Action {}
    /** Retry only a reported retriable error, within a separate bounded retry interval. Zero disables retry. */
    public record EndTransaction(String actor, boolean commit, int timeoutMillis, int retryMillis) implements Action {
        public EndTransaction { timeout(timeoutMillis); if(retryMillis!=0) timeout(retryMillis); }
    }
    /** Bounded negative read through the SUT; independent backend visibility must also be asserted. */
    public record NoCommittedRecords(int partition, int durationMillis, TopicRef topic) implements Action {
        public NoCommittedRecords(int partition, int durationMillis) { this(partition,durationMillis,TopicRef.primary()); }
        public NoCommittedRecords { Objects.requireNonNull(topic); if(partition<0) throw new IllegalArgumentException("negative partition"); timeout(durationMillis); }
    }
    /** Connect to the leader advertised by the SUT, not the backend control plane. */
    public record WireConnect(String actor,int partition,int timeoutMillis,String routeTopic) implements Action {
        public WireConnect(String actor,int partition,int timeoutMillis){this(actor,partition,timeoutMillis,"");}
        public WireConnect { name(actor); timeout(timeoutMillis); Objects.requireNonNull(routeTopic); if(partition<0 || !routeTopic.isEmpty() && routeTopic.isBlank()) throw new IllegalArgumentException("invalid wire route"); }
    }
    public record ProduceEntity(studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition partition,String value,Set<Integer> errors) {
        public ProduceEntity {Objects.requireNonNull(partition);Objects.requireNonNull(value);errors=Set.copyOf(errors);if(errors.isEmpty() || errors.stream().anyMatch(e->e<0 || e>Short.MAX_VALUE))throw new IllegalArgumentException("invalid Produce entity expectation");}
    }
    /** One exact name-addressed Produce on the retained socket, without retries or fan-out. */
    public record WireBatchProduce(String actor,int version,int acks,List<ProduceEntity> entities,int timeoutMillis) implements Action {
        public WireBatchProduce {name(actor);timeout(timeoutMillis);entities=List.copyOf(entities);if(!protocolVersion(version) || acks!=1 && acks!=-1 || entities.isEmpty() || entities.size()>64 || entities.stream().map(ProduceEntity::partition).distinct().count()!=entities.size())throw new IllegalArgumentException("invalid batched Produce");}
    }
    public enum AcksMode { ACKED, SEND_ONLY, UNAVAILABLE, RECOVERED }
    /** Exact Produce, with no response read for acks=0; unavailable uses a new unhandshaken socket to the retained peer. */
    public record WireAcksProduce(String actor,int partition,int version,int acks,String value,AcksMode mode,int timeoutMillis,TopicRef topic) implements Action {
        public WireAcksProduce(String actor,int partition,int version,int acks,String value,AcksMode mode,int timeoutMillis){this(actor,partition,version,acks,value,mode,timeoutMillis,TopicRef.primary());}
        public WireAcksProduce{Objects.requireNonNull(topic);name(actor);Objects.requireNonNull(value);Objects.requireNonNull(mode);timeout(timeoutMillis);if(partition<0 || !protocolVersion(version) || switch(mode){case ACKED->acks!=1 && acks!=-1;case SEND_ONLY->acks!=0;case UNAVAILABLE,RECOVERED->acks!=1;})throw new IllegalArgumentException("invalid exact acknowledgment policy");}
    }
    public enum ThrottleApi { PRODUCE, FETCH, METADATA }
    /** Exact response-field observation on an existing connection. No sleeping or retry based on the response value. */
    public record WireThrottleProbe(String actor,ThrottleApi api,int partition,int version,String value,OptionalInt expectedMillis,int timeoutMillis) implements Action {
        public WireThrottleProbe{name(actor);Objects.requireNonNull(api);Objects.requireNonNull(value);Objects.requireNonNull(expectedMillis);timeout(timeoutMillis);if(partition<0 || expectedMillis.orElse(0)<0 || (api==ThrottleApi.PRODUCE?version!=7:version!=12) || api!=ThrottleApi.PRODUCE && !value.isEmpty() || api==ThrottleApi.PRODUCE && expectedMillis.isEmpty())throw new IllegalArgumentException("invalid exact throttle probe");}
    }
    /** Native producer acknowledgement plus measured elapsed duration and observed client throttle hook. */
    public record NativeTimedProduce(String actor,int partition,String value,int minimumMillis,OptionalInt maximumExclusiveMillis,OptionalInt observedThrottleMillis,int timeoutMillis) implements Action {
        public NativeTimedProduce{name(actor);Objects.requireNonNull(value);Objects.requireNonNull(maximumExclusiveMillis);Objects.requireNonNull(observedThrottleMillis);timeout(timeoutMillis);if(partition<0 || minimumMillis<0 || minimumMillis>=timeoutMillis || maximumExclusiveMillis.isPresent() && (maximumExclusiveMillis.getAsInt()<=minimumMillis || maximumExclusiveMillis.getAsInt()>timeoutMillis) || observedThrottleMillis.orElse(1)<=0)throw new IllegalArgumentException("invalid native timing expectation");}
    }
    /** Single non-idempotent batch, in the record format its Produce version requires, on an exact-version connection to the advertised leader.
     * No retries or downgrade; an explicit per-partition error response is required. Whether the target supports the version is judged at preflight ({@link ExactWireVersions}). */
    public record WireProduce(String actor, int partition, int version, String value, int expectedError, int timeoutMillis, TopicRef topic) implements Action {
        public WireProduce(String actor, int partition, int version, String value, int expectedError, int timeoutMillis) { this(actor,partition,version,value,expectedError,timeoutMillis,TopicRef.primary()); }
        public WireProduce {
            Objects.requireNonNull(topic); name(actor); Objects.requireNonNull(value); timeout(timeoutMillis);
            if(partition<0 || !protocolVersion(version) || expectedError<Short.MIN_VALUE || expectedError>Short.MAX_VALUE)
                throw new IllegalArgumentException("invalid exact Produce exchange");
        }
    }
    public enum PartitionReadOperation { FETCH, LIST_OFFSETS }
    /** Name-addressed partition request, with explicit version and epoch. */
    public record WirePartitionRead(String actor,int partition,PartitionReadOperation operation,int version,int currentEpoch,int expectedError,int timeoutMillis,Optional<ActionRef> metadata,long fetchOffset,OptionalLong expectedHighWatermark,boolean requireRecords,String requiredToken,TopicRef topic) implements Action {
        public WirePartitionRead(String actor,int partition,PartitionReadOperation operation,int version,int currentEpoch,int expectedError,int timeoutMillis,Optional<ActionRef> metadata,long fetchOffset,OptionalLong expectedHighWatermark,boolean requireRecords,String requiredToken){this(actor,partition,operation,version,currentEpoch,expectedError,timeoutMillis,metadata,fetchOffset,expectedHighWatermark,requireRecords,requiredToken,TopicRef.primary());}
        @Override public List<Reference> references(){return metadata.map(r->List.of(new Reference(r,WireMetadata.class))).orElse(List.of());}
        public WirePartitionRead(String actor,int partition,PartitionReadOperation operation,int version,int currentEpoch,int expectedError,int timeoutMillis){this(actor,partition,operation,version,currentEpoch,expectedError,timeoutMillis,Optional.empty(),0,OptionalLong.empty(),false,"",TopicRef.primary());}
        public WirePartitionRead {
            Objects.requireNonNull(expectedHighWatermark);Objects.requireNonNull(requiredToken);Objects.requireNonNull(metadata);Objects.requireNonNull(topic);
            if(version==13){if(operation!=PartitionReadOperation.FETCH || metadata.isEmpty() || fetchOffset<0 || expectedHighWatermark.orElse(0)<0 || expectedError!=0 && (expectedHighWatermark.isPresent() || requireRecords || !requiredToken.isEmpty()) || !requiredToken.isEmpty() && !requireRecords || requiredToken.length()>128)throw new IllegalArgumentException("invalid explicit topic-ID Fetch");}
            else if(metadata.isPresent() || fetchOffset!=0 || expectedHighWatermark.isPresent() || requireRecords || !requiredToken.isEmpty())throw new IllegalArgumentException("explicit identity and extent require Fetch v13");
            name(actor); Objects.requireNonNull(operation); timeout(timeoutMillis);
            if(partition<0 || currentEpoch< -1 || expectedError<0 || expectedError>Short.MAX_VALUE || !protocolVersion(version)) throw new IllegalArgumentException("invalid exact partition read");
        }
    }
    /** Exact classic protocol requests. The member identity belongs to the actor, not its socket.
     * DISCOVER reconnects via the advertised coordinator; all other operations use that socket.
     * JOIN_STABLE and SYNC_OR_REJOIN are explicitly bounded client recovery algorithms. */
    public enum GroupOperation { DISCOVER, JOIN_PHASE_ONE, JOIN, JOIN_STABLE, SYNC, SYNC_OR_REJOIN, HEARTBEAT, LEAVE, COMMIT, FETCH }
    public record GroupExchange(String actor, GroupOperation operation, int expectedError, OptionalLong offset, boolean memberless, int timeoutMillis, String coordinatorWitness) implements Action {
        public GroupExchange {
            name(actor); Objects.requireNonNull(operation); Objects.requireNonNull(offset); Objects.requireNonNull(coordinatorWitness); timeout(timeoutMillis);
            if ((operation==GroupOperation.DISCOVER)==coordinatorWitness.isBlank()) throw new IllegalArgumentException("discovery must name a topology witness");
            if(expectedError<0 || expectedError>Short.MAX_VALUE) throw new IllegalArgumentException("invalid group error");
            boolean needsOffset=operation==GroupOperation.COMMIT || operation==GroupOperation.FETCH && expectedError==0;
            if(needsOffset!=offset.isPresent() || offset.isPresent() && offset.getAsLong()<0 || memberless && operation!=GroupOperation.COMMIT)
                throw new IllegalArgumentException("invalid group offset/memberless fields");
            if((operation==GroupOperation.DISCOVER || operation==GroupOperation.JOIN_STABLE || operation==GroupOperation.SYNC_OR_REJOIN) && expectedError!=0
                    || operation==GroupOperation.JOIN_PHASE_ONE && expectedError!=79)
                throw new IllegalArgumentException("invalid group recovery expectation");
        }
    }
    /** A deliberately non-success-only application observation. Retry is allowed only when the final outcome must succeed. */
    public enum AttemptOutcome { EITHER, FAILURE, ERROR_CODES, SUCCESS, CLIENT_FAILURE }
    public record ProduceAttempt(String actor,Record record,AttemptOutcome outcome,Set<Integer> errorCodes,int timeoutMillis,int retryMillis,String topic) implements Action {
        public ProduceAttempt(String actor,Record record,AttemptOutcome outcome,Set<Integer> errorCodes,int timeoutMillis,int retryMillis) { this(actor,record,outcome,errorCodes,timeoutMillis,retryMillis,""); }
        public ProduceAttempt {
            Objects.requireNonNull(topic); if(!topic.isEmpty() && (!(record.partition() instanceof Fixed) || topic.isBlank())) throw new IllegalArgumentException("explicit topic requires a fixed partition");
            name(actor); Objects.requireNonNull(record); Objects.requireNonNull(outcome); errorCodes=Set.copyOf(errorCodes); timeout(timeoutMillis);
            if((outcome==AttemptOutcome.ERROR_CODES)!=!errorCodes.isEmpty() || errorCodes.stream().anyMatch(e->e<=0||e>Short.MAX_VALUE) || retryMillis!=0 && outcome!=AttemptOutcome.SUCCESS) throw new IllegalArgumentException("invalid Produce outcome");
            if(retryMillis!=0) timeout(retryMillis);
        }
    }
    /** Commit must return an error; the transaction is unresolved until explicit cleanup. */
    public record FailedCommit(String actor,int timeoutMillis,OptionalInt expectedError) implements Action {
        public FailedCommit(String actor,int timeoutMillis) { this(actor,timeoutMillis,OptionalInt.empty()); }
        public FailedCommit { name(actor); timeout(timeoutMillis); Objects.requireNonNull(expectedError); if(expectedError.isPresent() && (expectedError.getAsInt()<=0 || expectedError.getAsInt()>Short.MAX_VALUE)) throw new IllegalArgumentException("invalid commit refusal code"); }
    }
    /** Dispose of a failed or fenced producer. Optional abort is an attempt, not proof that the transaction ended. */
    public record AbandonTransaction(String actor,boolean attemptAbort,int timeoutMillis) implements Action { public AbandonTransaction { name(actor); timeout(timeoutMillis); } }
    /** Read for the whole declared interval, not merely until an expected prefix is seen. */
    public record ReadValuesWindow(int partition,studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation isolation,List<String> values,int durationMillis,Set<String> optionalValues,String logWitness,String topic) implements Action {
        public ReadValuesWindow(int partition,studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation isolation,List<String> values,int durationMillis,Set<String> optionalValues,String logWitness) { this(partition,isolation,values,durationMillis,optionalValues,logWitness,""); }
        public ReadValuesWindow(int partition,studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation isolation,List<String> values,int durationMillis) { this(partition,isolation,values,durationMillis,Set.of(),""); }
        public ReadValuesWindow { Objects.requireNonNull(topic); if(!topic.isEmpty() && topic.isBlank()) throw new IllegalArgumentException("blank topic"); if(partition<0) throw new IllegalArgumentException("invalid partition"); Objects.requireNonNull(isolation); values=List.copyOf(values); optionalValues=Set.copyOf(optionalValues); Objects.requireNonNull(logWitness); if(!Collections.disjoint(values,optionalValues)||!optionalValues.isEmpty() && logWitness.isBlank()) throw new IllegalArgumentException("ambiguous read values"); timeout(durationMillis); }
    }
    /** Classic exact-wire transaction operations. Negative probes may intentionally use stale identities.
     * DISCOVER opens the advertised coordinator and leader connections; INIT adopts only a successful response.
     * ENROL, PRODUCE and END reuse the current tuple; only successful Produce advances its sequence. */
    public enum TransactionOperation { DISCOVER, INIT, ENROL, PRODUCE, END }
    public enum WireOutcome { EXACT, NONZERO, ANY }
    /** Route of a native exact-version probe, independently resolved before the exchange. */
    public enum ProbeRoute { ANY_BROKER, LEADER, GROUP_COORDINATOR, TRANSACTION_COORDINATOR, CONNECTION_LOCAL }
    /** The same minimal protocol operation on two independent, initially unused single-partition namespaces.
     * Each leg establishes its own group and transactional identity, then opens a fresh handshaken wire connection.
     * Only the tagged leg includes the declared unknown body tag. No retry of the measured exchange. */
    public record ProtocolProbePair(String actor,int api,int version,ProbeRoute route,String plainTopic,String taggedTopic,studio.goodlabs.kafka.kestrel.domain.kafka.UnknownBodyTag tag,int timeoutMillis) implements Action {
        public ProtocolProbePair {
            name(actor); timeout(timeoutMillis); Objects.requireNonNull(route); Objects.requireNonNull(tag);
            if(api<0 || api>Short.MAX_VALUE || version<0 || version>Short.MAX_VALUE || plainTopic==null || taggedTopic==null || !plainTopic.matches("[A-Za-z][A-Za-z0-9_-]{0,63}") || !taggedTopic.matches("[A-Za-z][A-Za-z0-9_-]{0,63}") || plainTopic.equals(taggedTopic)) throw new IllegalArgumentException("invalid protocol probe pair");
        }
        public studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolProbeOracle.Expectation expectation(){return new studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolProbeOracle.Expectation(actor,api,version,studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolProbeOracle.Route.valueOf(route.name()),plainTopic,taggedTopic,tag,timeoutMillis);}
    }
    /** One native client issues a multi-topic Metadata request, then one ProduceSync batch.
     * The adapter reports actual per-topic results; no expected verdict is passed to it. */
    public record ScopedTopicExchange(String actor,Map<String,String> values,int metadataTimeoutMillis,int timeoutMillis) implements Action {
        public ScopedTopicExchange {name(actor);timeout(metadataTimeoutMillis);timeout(timeoutMillis);values=Map.copyOf(values);if(values.size()<2||values.size()>64||values.keySet().stream().anyMatch(String::isBlank)||values.values().stream().anyMatch(String::isEmpty))throw new IllegalArgumentException("invalid scoped topic exchange");}
    }
    public record ShareCoordinatorLookup(String actor,studio.goodlabs.kafka.kestrel.domain.kafka.ShareCoordinatorKey key,int timeoutMillis) implements Action {public ShareCoordinatorLookup{name(actor);Objects.requireNonNull(key);timeout(timeoutMillis);}}
    /** Start one exact classic InitProducerID v3 with a fresh (-1/-1) identity. */
    public record StartTransactionInit(String actor,int timeoutMillis) implements Action { public StartTransactionInit{name(actor);timeout(timeoutMillis);} }
    /** Await the named outstanding operation; a rejected response adopts no identity. */
    public record AwaitTransactionInit(String actor,ActionRef start,boolean requireSuccess) implements Action { public AwaitTransactionInit{name(actor);Objects.requireNonNull(start);}
        @Override public List<Reference> references(){return List.of(new Reference(start,StartTransactionInit.class));} }
    /** If the old init succeeded, use only its actual tuple to probe enrol, Produce and commit. A rejected init must not send these operations. */
    public record ProbeSupersededTransaction(String actor,String peerActor,String value,int timeoutMillis) implements Action {public ProbeSupersededTransaction{name(actor);name(peerActor);timeout(timeoutMillis);if(actor.equals(peerActor)||value.isBlank())throw new IllegalArgumentException("invalid superseded transaction probe");}}
    public record TransactionExchange(String actor, TransactionOperation operation, WireOutcome outcome, int errorCode,
                                      String value, Optional<Boolean> commit, int epochDelta, boolean requireNewIdentity, int timeoutMillis, OptionalInt version, OptionalInt transactionTimeoutMillis) implements Action {
        public TransactionExchange(String actor,TransactionOperation operation,WireOutcome outcome,int errorCode,String value,Optional<Boolean> commit,int epochDelta,boolean requireNewIdentity,int timeoutMillis,OptionalInt version) {this(actor,operation,outcome,errorCode,value,commit,epochDelta,requireNewIdentity,timeoutMillis,version,OptionalInt.empty());}
        public TransactionExchange(String actor,TransactionOperation operation,WireOutcome outcome,int errorCode,String value,Optional<Boolean> commit,int epochDelta,boolean requireNewIdentity,int timeoutMillis) {this(actor,operation,outcome,errorCode,value,commit,epochDelta,requireNewIdentity,timeoutMillis,OptionalInt.empty());}
        public TransactionExchange {
            Objects.requireNonNull(version); Objects.requireNonNull(transactionTimeoutMillis);
            if(transactionTimeoutMillis.isPresent() && (operation!=TransactionOperation.INIT || transactionTimeoutMillis.getAsInt()<1 || transactionTimeoutMillis.getAsInt()>120000))throw new IllegalArgumentException("invalid transaction timeout");
            if(version.isPresent() && (version.getAsInt()!=1 || operation!=TransactionOperation.INIT && operation!=TransactionOperation.END))throw new IllegalArgumentException("explicit v1 is supported only for InitProducerID and EndTxn");
            name(actor); Objects.requireNonNull(operation); Objects.requireNonNull(outcome); Objects.requireNonNull(value); Objects.requireNonNull(commit); timeout(timeoutMillis);
            if(errorCode<0 || errorCode>Short.MAX_VALUE || outcome!=WireOutcome.EXACT && errorCode!=0 ||
                    (operation==TransactionOperation.END)!=commit.isPresent() || operation!=TransactionOperation.END && epochDelta!=0 || epochDelta<0 || epochDelta>100 ||
                    operation!=TransactionOperation.PRODUCE && !value.isEmpty() || operation==TransactionOperation.PRODUCE && value.isEmpty() ||
                    requireNewIdentity && (operation!=TransactionOperation.INIT || outcome!=WireOutcome.EXACT || errorCode!=0) ||
                    (operation==TransactionOperation.DISCOVER || operation==TransactionOperation.INIT || operation==TransactionOperation.ENROL) && (outcome!=WireOutcome.EXACT || errorCode!=0))
                throw new IllegalArgumentException("invalid classic transaction exchange");
        }
    }
    /** Stage an offset with the initialized transaction actor's actual PID/epoch, over two already established coordinator routes. */
    public record StageTransactionalOffset(String transactionActor,String groupActor,long offset,int timeoutMillis) implements Action {
        public StageTransactionalOffset {name(transactionActor);name(groupActor);timeout(timeoutMillis);if(transactionActor.equals(groupActor) || offset<0)throw new IllegalArgumentException("invalid staged transaction offset");}
    }
    /** RequireStable OffsetFetch v7, exact topic/partition error and offset; optional bounded retry of unstable replies only. */
    public record StableOffsetFetch(String actor,int partitionError,OptionalLong offset,int timeoutMillis,boolean retryUnstable) implements Action {
        public StableOffsetFetch {name(actor);timeout(timeoutMillis);Objects.requireNonNull(offset);if((partitionError!=0 && partitionError!=88) || (partitionError==0)!=offset.isPresent() || offset.orElse(0)<0 || retryUnstable && partitionError!=0)throw new IllegalArgumentException("invalid stable OffsetFetch expectation");}
    }
    /** Independent native producer seed; topic and partition are explicit, not recipe naming conventions. */
    public record SeedRecord(String topic,int partition,String value,int timeoutMillis) implements Action {
        public SeedRecord { if(topic.isBlank() || partition<0) throw new IllegalArgumentException("invalid seed target"); Objects.requireNonNull(value); timeout(timeoutMillis); }
    }
    /** Poll one expected input record and send its declared result in the currently open group transaction. */
    public record ProcessOne(String actor,String input,String output,int timeoutMillis) implements Action {
        public ProcessOne { name(actor); Objects.requireNonNull(input); Objects.requireNonNull(output); timeout(timeoutMillis); }
    }
    public record FinalizedFeature(String feature,int level,int timeoutMillis) implements Action {
        public FinalizedFeature { if(feature.isBlank() || level<0 || level>Short.MAX_VALUE) throw new IllegalArgumentException("invalid feature expectation"); timeout(timeoutMillis); }
    }
    public record Checkpoint(String name) implements Action { public Checkpoint { ActorWorkload.name(name); } }

    public ActorWorkload {
        Objects.requireNonNull(topic); if(initiallyAbsentPartitions<0 || initiallyAbsentPartitions>256)throw new IllegalArgumentException("invalid future primary partition count"); if(topic.isBlank()) throw new IllegalArgumentException("workload topic is required");
        actors=nonempty(actors); actions=nonempty(actions); interventionCheckpoints=List.copyOf(interventionCheckpoints);
        interventionCheckpoints.forEach(ActorWorkload::name);
        if(new HashSet<>(interventionCheckpoints).size()!=interventionCheckpoints.size()) throw new IllegalArgumentException("duplicate intervention checkpoint");
        if(actors.size()>16 || actions.size()>256) throw new IllegalArgumentException("actor plan exceeds bounds");
        if(actions.stream().map(PlannedAction::id).distinct().count()!=actions.size()) throw new IllegalArgumentException("duplicate action id in the plan");
        Map<String,Actor> declarations=new HashMap<>();
        for(var actor:actors) if(declarations.put(actor.id(),actor)!=null) throw new IllegalArgumentException("duplicate actor " + actor.id());
        Set<String> opened=new HashSet<>(), closed=new HashSet<>(), bound=new HashSet<>(), checkpoints=new HashSet<>();
        Map<String,Integer> pending=new HashMap<>();
        Set<String> transactions=new HashSet<>(), failedTransactions=new HashSet<>();
        Map<String,Integer> wireRoutes=new HashMap<>();
        Set<String> alternateWireRoutes=new HashSet<>();
        Map<String,String> wireRouteTopics=new HashMap<>();
        Map<String,AdminRoute> adminRoutes=new HashMap<>();
        Set<String> controllerActors=new HashSet<>(), controllerPrefixes=new HashSet<>();
        Map<String,Set<Integer>> directPartitions=new HashMap<>();
        Set<String> groupConnections=new HashSet<>(), groupMembers=new HashSet<>(), joinedMembers=new HashSet<>();
        Set<String> abandonable=new HashSet<>();
        Set<String> polling = new HashSet<>(), fetchReady = new HashSet<>();
        Map<String,Set<OffsetValue>> polled = new HashMap<>();
        Set<String> txnConnections=new HashSet<>(), txnIdentities=new HashSet<>(), txnEnrolled=new HashSet<>();
        var lookups=new HashMap<ActionId,LookupCoordinator>();
        Map<ActionId,CaptureLeaderEpoch> epochCaptures=new HashMap<>();
        Map<String,Set<String>> subscriptions=new HashMap<>();
        Map<String,Set<Integer>> pausedFetch=new HashMap<>();
        Set<String> metadataConnections=new HashSet<>();
        Set<String> discovery=new HashSet<>(), keyedProducers=new HashSet<>();
        Map<ActionId,ProduceKeyed> keyedBatches=new HashMap<>(); Set<String> polledBatches=new HashSet<>();
        Map<ActionId,ResolveTransaction> resolutions=new HashMap<>();
        Map<String,ActionId> unsettledResolutions=new HashMap<>();
        Set<ActionId> recoveredResolutions=new HashSet<>();
        Map<String,List<String>> metadataPending=new HashMap<>();
        Map<String,ExternalOpen> external=new HashMap<>();Map<String,Integer> externalSent=new HashMap<>();
        Map<String,ActionId> memberPending=new HashMap<>(), rawPending=new HashMap<>(),offsetPending=new HashMap<>();
        Map<String,ActionId> initPending=new HashMap<>(); Map<String,AwaitTransactionInit> completedInits=new HashMap<>(); Set<String> probedInits=new HashSet<>();
        Set<String> rawActors=new HashSet<>();Map<ActionId,String> rawCompleted=new HashMap<>();Set<ActionId> rawChecked=new HashSet<>();
        Map<ActionId,Action> planById=new HashMap<>();Map<ActionId,Integer> position=new HashMap<>();
        int ordinal=0;
        for(var planned:actions) {
            var action=planned.action();var id=planned.id();
            ordinal++;
            for(var reference:action.references()) {
                var target=planById.get(reference.ref().id());
                if(target==null) throw new IllegalArgumentException("action '"+id+"' references '"+reference.ref()+"', which is not an earlier action of this plan");
                if(!reference.kind().isInstance(target)) throw new IllegalArgumentException("action '"+id+"' references '"+reference.ref()+"', which is a "+target.getClass().getSimpleName()+", not a "+reference.kind().getSimpleName());
            }
            planById.put(id,action);position.put(id,ordinal);
            if(action instanceof ProtocolProbePair a){active(declarations,opened,closed,a.actor(),Role.WIRE);}
            else if(action instanceof ScopedTopicExchange a){active(declarations,opened,closed,a.actor(),Role.PRODUCER);}
            else if(action instanceof ShareCoordinatorLookup a){active(declarations,opened,closed,a.actor(),Role.WIRE);if(!a.key().topic().equals(topic))throw new IllegalArgumentException("share lookup requires primary topic");}
            else if(action instanceof StartTransactionInit a){
                active(declarations,opened,closed,a.actor(),Role.CLASSIC_TRANSACTION_WIRE);
                if(!txnConnections.contains(a.actor())||txnIdentities.contains(a.actor())||completedInits.containsKey(a.actor())||initPending.putIfAbsent(a.actor(),id)!=null)throw new IllegalArgumentException("init requires an unused idle transaction actor");
            } else if(action instanceof AwaitTransactionInit a){
                active(declarations,opened,closed,a.actor(),Role.CLASSIC_TRANSACTION_WIRE);
                if(!Objects.equals(initPending.remove(a.actor()),a.start().id()))throw new IllegalArgumentException("init await requires exact pending operation");
                completedInits.put(a.actor(),a);if(a.requireSuccess())txnIdentities.add(a.actor());
            } else if(action instanceof ProbeSupersededTransaction a){
                active(declarations,opened,closed,a.actor(),Role.CLASSIC_TRANSACTION_WIRE);active(declarations,opened,closed,a.peerActor(),Role.CLASSIC_TRANSACTION_WIRE);
                var old=completedInits.get(a.actor());var peer=completedInits.get(a.peerActor());
                if(old==null||old.requireSuccess()||peer==null||!peer.requireSuccess()||position.get(peer.start().id())<=position.get(old.start().id())||!declarations.get(a.actor()).transactionalId().equals(declarations.get(a.peerActor()).transactionalId())||!probedInits.add(a.actor()))throw new IllegalArgumentException("probe requires a completed conditional init and a later successful init of the same transaction");
            } else if(action instanceof OffsetRequest a){
                active(declarations,opened,closed,a.actor(),Role.CLASSIC_GROUP_WIRE);
                if(!groupConnections.contains(a.actor()) || memberPending.containsKey(a.actor()))throw new IllegalArgumentException("offset request requires an idle bound coordinator connection");
                if(a.mode()==OffsetMode.DEPART){var pendingOrdinal=offsetPending.remove(a.actor());if(!Objects.equals(pendingOrdinal,a.start().map(ActionRef::id).orElse(null)) || !(planById.get(a.start().orElseThrow().id()) instanceof OffsetRequest start) || !start.group().equals(a.group()))throw new IllegalArgumentException("departure requires its outstanding commit");closed.add(a.actor());groupConnections.remove(a.actor());}
                else {if(offsetPending.containsKey(a.actor()))throw new IllegalArgumentException("offset request already outstanding");if(a.mode()==OffsetMode.START_COMMIT)offsetPending.put(a.actor(),id);}
            } else if(action instanceof MemberRequest a){
                active(declarations,opened,closed,a.actor(),Role.CLASSIC_GROUP_WIRE);active(declarations,opened,closed,a.memberActor(),Role.CLASSIC_GROUP_WIRE);
                if(!groupConnections.contains(a.actor()) || (memberPending.containsKey(a.actor()) || offsetPending.containsKey(a.actor())) || !joinedMembers.contains(a.memberActor()) || !declarations.get(a.actor()).group().equals(declarations.get(a.memberActor()).group()))throw new IllegalArgumentException("member request requires a free bound connection and established member of the same group");
                if(a.operation()==MemberOperation.HEARTBEAT){active(declarations,opened,closed,a.generationActor(),Role.CLASSIC_GROUP_WIRE);if(!joinedMembers.contains(a.generationActor()) || !declarations.get(a.actor()).group().equals(declarations.get(a.generationActor()).group()))throw new IllegalArgumentException("generation source must belong to same group");}
                if(a.outstanding())memberPending.put(a.actor(),id);
            } else if(action instanceof AwaitMemberRequest a){
                active(declarations,opened,closed,a.actor(),Role.CLASSIC_GROUP_WIRE);if(!Objects.equals(memberPending.remove(a.actor()),a.start().id()))throw new IllegalArgumentException("member await requires its exact outstanding request");
            } else if(action instanceof OpenRawProducer a){
                var declaration=declarations.get(a.actor());if(declaration==null || declaration.role()!=Role.PRODUCER || declaration.maxInflight()!=1 || declaration.producerProfile().isPresent() || declaration.metadataMinAgeMillis()!=0 || declaration.metadataMaxAgeMillis()!=0 || !opened.add(a.actor()))throw new IllegalArgumentException("invalid raw producer open");rawActors.add(a.actor());
            } else if(action instanceof StartRawProduce a){
                active(declarations,opened,closed,a.actor(),Role.PRODUCER);if(!rawActors.contains(a.actor()) || pending.containsKey(a.actor()) || rawPending.putIfAbsent(a.actor(),id)!=null)throw new IllegalArgumentException("raw request requires an idle profiled producer");
            } else if(action instanceof AwaitRawProduce a){
                active(declarations,opened,closed,a.actor(),Role.PRODUCER);if(!Objects.equals(rawPending.remove(a.actor()),a.start().id()))throw new IllegalArgumentException("raw await requires its exact outstanding request");rawCompleted.put(a.start().id(),a.actor());
            } else if(action instanceof CheckRawConnection a){
                active(declarations,opened,closed,a.actor(),Role.PRODUCER);if(!a.actor().equals(rawCompleted.get(a.start().id())) || !rawChecked.add(a.start().id()))throw new IllegalArgumentException("raw connection check requires one completed request");
            } else if(action instanceof ExternalOpen a){
                var declaration=declarations.get(a.actor());if(declaration==null || declaration.role()!=Role.EXTERNAL_NATIVE || !opened.add(a.actor()))throw new IllegalArgumentException("invalid external native actor open");external.put(a.actor(),a);
            } else if(action instanceof ExternalSend a){
                active(declarations,opened,closed,a.actor(),Role.EXTERNAL_NATIVE);var prior=external.get(a.actor());if(prior==null || prior.role()!=ExternalRole.PRODUCER || externalSent.merge(a.actor(),a.values().size(),Integer::sum)>256)throw new IllegalArgumentException("invalid external producer input");
            } else if(action instanceof ExternalFinish a){
                active(declarations,opened,closed,a.actor(),Role.EXTERNAL_NATIVE);var prior=external.remove(a.actor());if(prior==null || (prior.role()==ExternalRole.PRODUCER? !a.values().isEmpty() || externalSent.getOrDefault(a.actor(),0)==0 : a.values().size()!=prior.readCount()))throw new IllegalArgumentException("invalid external finish expectation");closed.add(a.actor());
            } else if(action instanceof ProbeApiVersions a){
                active(declarations,opened,closed,a.actor(),Role.WIRE);
            } else if(action instanceof MetadataPipeline a){
                active(declarations,opened,closed,a.actor(),Role.WIRE);
                if(a.mode()==PipelineMode.SEND){if(metadataPending.putIfAbsent(a.actor(),a.topics())!=null)throw new IllegalArgumentException("pipeline already pending");metadataConnections.add(a.actor());}
                else {if(!a.topics().equals(metadataPending.get(a.actor())))throw new IllegalArgumentException("pipeline must drain the declared ordered requests");if(a.mode()==PipelineMode.DRAIN)metadataPending.remove(a.actor());}
            } else if(action instanceof OpenKeyedProducer a){
                var d=declarations.get(a.actor());if(d==null || d.role()!=Role.PRODUCER || d.maxInflight()!=1 || d.producerProfile().isPresent() || d.metadataMinAgeMillis()!=0 || d.metadataMaxAgeMillis()!=0 || !opened.add(a.actor()))throw new IllegalArgumentException("invalid keyed producer open");keyedProducers.add(a.actor());
            } else if(action instanceof ProduceKeyed a){
                active(declarations,opened,closed,a.actor(),Role.PRODUCER);if(!keyedProducers.contains(a.actor()))throw new IllegalArgumentException("keyed batch requires native partitioner");keyedBatches.put(id,a);
            } else if(action instanceof PollProduced a){
                active(declarations,opened,closed,a.actor(),Role.MANUAL_GROUP_CONSUMER);active(declarations,opened,closed,a.producer(),Role.PRODUCER);var prior=keyedBatches.get(a.produce().id());if(prior==null || !prior.actor().equals(a.producer()) || !polledBatches.add(a.actor()+":"+a.produce().id()) || polling.contains(a.actor()))throw new IllegalArgumentException("poll requires preceding distinct keyed batch");
            } else if(action instanceof OpenAbandonablePoll a) {
                var actor=declarations.get(a.actor());
                if(actor==null || actor.role()!=Role.SUBSCRIBED_CONSUMER || actor.metadataMinAgeMillis()!=0 || !opened.add(a.actor()) || !polling.add(a.actor()) || !abandonable.add(a.actor()))throw new IllegalArgumentException("invalid abandonable poll open");
            } else if(action instanceof ResetAbandonablePoll a) {
                active(declarations,opened,closed,a.actor(),Role.SUBSCRIBED_CONSUMER);
                if(!abandonable.remove(a.actor()) || !polling.remove(a.actor()))throw new IllegalArgumentException("reset requires outstanding abandonable poll");
                closed.add(a.actor());
            } else if(action instanceof OpenSubscription a) {
                if(!declarations.containsKey(a.actor()) || declarations.get(a.actor()).role()!=Role.SUBSCRIBED_CONSUMER || !opened.add(a.actor()))throw new IllegalArgumentException("invalid explicit subscription open");
                subscriptions.put(a.actor(),Set.copyOf(a.topics()));
            } else if(action instanceof PollTopicRecords a) {
                active(declarations,opened,closed,a.actor(),Role.SUBSCRIBED_CONSUMER);
                if(!subscriptions.containsKey(a.actor()) || a.records().stream().anyMatch(r->!subscriptions.get(a.actor()).contains(r.topic())) || polling.contains(a.actor()))throw new IllegalArgumentException("topic poll requires matching idle explicit subscription");
            } else if(action instanceof OpenDiscovery a) {
                var actor=declarations.get(a.actor());
                if(actor==null || !Set.of(Role.PRODUCER,Role.SUBSCRIBED_CONSUMER).contains(actor.role()) || !opened.add(a.actor()) || actor.producerProfile().isPresent() || actor.metadataMinAgeMillis()!=0 || (actor.role()==Role.SUBSCRIBED_CONSUMER && (a.deliveryMillis()!=0 || a.unknownTopicRetries().isPresent() || a.allowAutoCreation())))throw new IllegalArgumentException("invalid discovery actor open");
                discovery.add(a.actor());
            } else if(action instanceof AwaitDiscovery a) {
                active(declarations,opened,closed,a.actor(),null);
                if(!discovery.contains(a.actor()) || a.requirePendingProduce() && pending.getOrDefault(a.actor(),0)==0)throw new IllegalArgumentException("discovery requires a profiled client and declared outstanding operation");
            } else if(action instanceof Open a) {
                if(!declarations.containsKey(a.actor()) || Set.of(Role.DIRECT_CONSUMER,Role.MANUAL_GROUP_CONSUMER,Role.EXTERNAL_NATIVE).contains(declarations.get(a.actor()).role()) || !opened.add(a.actor())) throw new IllegalArgumentException("invalid open " + a.actor());
            } else if(action instanceof OpenDirectConsumer a) {
                if(!declarations.containsKey(a.actor()) || declarations.get(a.actor()).role()!=Role.DIRECT_CONSUMER || !opened.add(a.actor())) throw new IllegalArgumentException("invalid direct consumer open");
                directPartitions.put(a.actor(),Set.copyOf(a.partitions().stream().map(DirectPartition::partition).toList()));
            } else if(action instanceof OpenGroupConsumer a) {
                if(!declarations.containsKey(a.actor()) || declarations.get(a.actor()).role()!=Role.MANUAL_GROUP_CONSUMER || !opened.add(a.actor())) throw new IllegalArgumentException("invalid manual group open");
            } else if(action instanceof CommitRecord a) {
                active(declarations,opened,closed,a.actor(),Role.MANUAL_GROUP_CONSUMER);
                if(polled.getOrDefault(a.actor(),Set.of()).stream().noneMatch(r->r.partition()==a.partition() && r.offset()==a.offset())) throw new IllegalArgumentException("commit record must have been consumed");
            } else if(action instanceof NativeListOffset a) {
                active(declarations,opened,closed,a.actor(),null);
                if(!Set.of(Role.MANUAL_GROUP_CONSUMER,Role.DIRECT_CONSUMER,Role.SUBSCRIBED_CONSUMER).contains(declarations.get(a.actor()).role()) || polling.contains(a.actor()) || subscriptions.containsKey(a.actor())) throw new IllegalArgumentException("ListOffsets requires an idle primary-topic native consumer");
            } else if(action instanceof AwaitDirectFetch a) {
                active(declarations,opened,closed,a.actor(),Role.DIRECT_CONSUMER);
                if(!fetchReady.add(a.actor())) throw new IllegalArgumentException("first Fetch readiness is single-use per actor");
            } else if(action instanceof SetFetchPaused a) {
                active(declarations,opened,closed,a.actor(),Role.SUBSCRIBED_CONSUMER);
                if(polling.contains(a.actor()) || subscriptions.containsKey(a.actor()))throw new IllegalArgumentException("pause requires idle primary-topic subscription");
                var paused=pausedFetch.computeIfAbsent(a.actor(),k->new HashSet<>());
                for(int partition:a.partitions())if(a.paused()?!paused.add(partition):!paused.remove(partition))throw new IllegalArgumentException("pause transition differs from current state");
            } else if(action instanceof PollRecords a) {
                active(declarations,opened,closed,a.actor(),null);
                if(!Set.of(Role.DIRECT_CONSUMER,Role.SUBSCRIBED_CONSUMER,Role.MANUAL_GROUP_CONSUMER).contains(declarations.get(a.actor()).role()) || polling.contains(a.actor()) || subscriptions.containsKey(a.actor())) throw new IllegalArgumentException("poll requires an idle primary-topic native consumer");
                if(a.allowTrailing() && declarations.get(a.actor()).role()!=Role.MANUAL_GROUP_CONSUMER) throw new IllegalArgumentException("prefix poll requires explicit manual group profile");
                if(declarations.get(a.actor()).role()==Role.MANUAL_GROUP_CONSUMER) polled.computeIfAbsent(a.actor(),k->new HashSet<>()).addAll(a.records());
                if(declarations.get(a.actor()).role()==Role.SUBSCRIBED_CONSUMER && a.expectedError()!=0) throw new IllegalArgumentException("subscription exact polls require successful records");
                if(declarations.get(a.actor()).role()==Role.DIRECT_CONSUMER && a.records().stream().anyMatch(r->!directPartitions.get(a.actor()).contains(r.partition()))) throw new IllegalArgumentException("poll expects an unassigned partition");
            } else if(action instanceof PollNative a) {
                active(declarations,opened,closed,a.actor(),null);
                if(!Set.of(Role.SUBSCRIBED_CONSUMER,Role.DIRECT_CONSUMER).contains(declarations.get(a.actor()).role()) || polling.contains(a.actor()) || subscriptions.containsKey(a.actor())) throw new IllegalArgumentException("native poll needs an idle primary-topic subscription or direct assignment");
            } else if(action instanceof CommitConsumed a) {
                active(declarations,opened,closed,a.actor(),Role.CONSUMER);
            } else if(action instanceof StartPollWindow a) {
                active(declarations,opened,closed,a.actor(),Role.SUBSCRIBED_CONSUMER);
                if(subscriptions.containsKey(a.actor()) || !polling.add(a.actor())) throw new IllegalArgumentException("primary-topic poll worker required and not already running");
            } else if(action instanceof JoinPollWindow a) {
                active(declarations,opened,closed,a.actor(),Role.SUBSCRIBED_CONSUMER);
                if(abandonable.contains(a.actor()) || !polling.remove(a.actor())) throw new IllegalArgumentException("no poll worker to join");
            } else if(action instanceof EstablishRouting a) {
                active(declarations,opened,closed,a.actor(),Role.WIRE);
            } else if(action instanceof CreateTopics a) {
                active(declarations,opened,closed,a.actor(),Role.WIRE);
            } else if(action instanceof ControllerExchange a) {
                active(declarations,opened,closed,a.actor(),Role.WIRE);
                if(metadataPending.containsKey(a.actor()))throw new IllegalArgumentException("controller exchange with outstanding Metadata pipeline");
                if(a.create()){if(adminRoutes.containsKey(a.actor()) || !controllerPrefixes.add(a.topicPrefix()))throw new IllegalArgumentException("controller creation actor profile or topic prefix reused");controllerActors.add(a.actor());}
                else metadataConnections.add(a.actor());
            } else if(action instanceof TopicAdmin a) {
                active(declarations,opened,closed,a.actor(),Role.WIRE);
                if(controllerActors.contains(a.actor()))throw new IllegalArgumentException("controller actor cannot change native client profile");
                var previous=adminRoutes.putIfAbsent(a.actor(),a.route());
                if(previous!=null && previous!=a.route())throw new IllegalArgumentException("admin actor cannot change route");
            } else if(action instanceof WireInitProducerId a) {
                active(declarations,opened,closed,a.actor(),Role.WIRE);
            } else if(action instanceof WireListOffset a) {
                active(declarations,opened,closed,a.actor(),Role.WIRE);
                if(!routedTo(a.actor(),wireRoutes,wireRouteTopics,a.topic().resolve(topic),a.partition())) throw new IllegalArgumentException("ListOffsets requires declared route");
            } else if(action instanceof Close a) {
                active(declarations,opened,closed,a.actor(),null);
                if(initPending.containsKey(a.actor()) || (memberPending.containsKey(a.actor()) || offsetPending.containsKey(a.actor())) || rawPending.containsKey(a.actor()))throw new IllegalArgumentException("closing actor with an outstanding request");
                if(metadataPending.containsKey(a.actor()))throw new IllegalArgumentException("closing actor with undrained Metadata pipeline");
                if(polling.contains(a.actor())) throw new IllegalArgumentException("closing actor with unjoined poll worker");
                if(pending.getOrDefault(a.actor(),0)!=0) throw new IllegalArgumentException("closing actor with pending Produce");
                if(transactions.contains(a.actor()) || failedTransactions.contains(a.actor())) throw new IllegalArgumentException("closing actor with open or unresolved transaction");
                closed.add(a.actor());
            } else if(action instanceof LookupCoordinator a) {
                active(declarations,opened,closed,a.actor(),Role.WIRE);
                lookups.put(id,a);
            } else if(action instanceof BatchOffsetFetch a) {
                if((memberPending.containsKey(a.actor()) || offsetPending.containsKey(a.actor())))throw new IllegalArgumentException("group connection has outstanding member request");
                active(declarations,opened,closed,a.actor(),Role.CLASSIC_GROUP_WIRE);
                if(!groupConnections.contains(a.actor()))throw new IllegalArgumentException("batch fetch requires a bound group connection");
            } else if(action instanceof BindGroupCoordinator a) {
                active(declarations,opened,closed,a.actor(),Role.CLASSIC_GROUP_WIRE);
                active(declarations,opened,closed,a.lookupActor(),Role.WIRE);
                var lookup=lookups.get(a.lookup().id());var group=declarations.get(a.actor()).group();
                if(lookup==null || !lookup.actor().equals(a.lookupActor()) || lookup.kind()!=CoordinatorKind.GROUP || lookup.keys().stream().noneMatch(key->key.key().equals(group) && key.expectedError()==0))throw new IllegalArgumentException("group binding requires a preceding successful lookup for the actor group");
                if(!groupConnections.add(a.actor()))throw new IllegalArgumentException("group binding requires an unbound actor");
            } else if(action instanceof InitAtCoordinator a) {
                active(declarations,opened,closed,a.actor(),Role.WIRE);
                var lookup=lookups.get(a.lookup().id());
                if(lookup==null || !lookup.actor().equals(a.actor()) || lookup.kind()!=CoordinatorKind.TRANSACTION || lookup.keys().stream().noneMatch(key->key.key().equals(a.key()) && key.expectedError()==0))throw new IllegalArgumentException("InitProducerID requires a preceding successful transaction coordinator binding on the same actor");
            } else if(action instanceof CaptureLeaderEpoch a) {
                active(declarations,opened,closed,a.actor(),Role.WIRE);
                if(a.prior().isPresent()){var prior=epochCaptures.get(a.prior().get().id());if(prior==null || !prior.actor().equals(a.actor()) || prior.partition()!=a.partition())throw new IllegalArgumentException("epoch capture requires preceding same actor and partition");}
                epochCaptures.put(id,a);
            } else if(action instanceof EpochEndOffset a) {
                active(declarations,opened,closed,a.actor(),Role.WIRE);
                var current=epochCaptures.get(a.current().id());var requested=epochCaptures.get(a.requested().id());
                if(position.get(a.requested().id())>position.get(a.current().id()) || alternateWireRoutes.contains(a.actor()) || !Objects.equals(wireRoutes.get(a.actor()),a.partition()) || current==null || requested==null || !current.actor().equals(a.actor()) || !requested.actor().equals(a.actor()) || current.partition()!=a.partition() || requested.partition()!=a.partition())throw new IllegalArgumentException("epoch lookup requires retained route and preceding captures");
            } else if(action instanceof WireMetadata a) {
                if(metadataPending.containsKey(a.actor()))throw new IllegalArgumentException("Metadata exchange with outstanding pipeline");
                if(!metadataConnections.add(a.actor()) && a.retryFreshTransport())throw new IllegalArgumentException("transport retry requires a fresh Metadata actor");
                active(declarations,opened,closed,a.actor(),Role.WIRE);
            } else if(action instanceof Metadata a) {
                if(rawPending.containsKey(a.actor()))throw new IllegalArgumentException("native raw request outstanding");
                producer(declarations,opened,closed,a.actor());
            } else if(action instanceof Produce a) {
                if(rawPending.containsKey(a.actor()))throw new IllegalArgumentException("native raw request outstanding");
                if(keyedProducers.contains(a.actor()))throw new IllegalArgumentException("manual Produce on keyed actor");
                producer(declarations,opened,closed,a.actor());
                if(declarations.get(a.actor()).role()==Role.TRANSACTIONAL_PRODUCER && !transactions.contains(a.actor()))
                    throw new IllegalArgumentException("transactional Produce outside transaction");
                if(pending.getOrDefault(a.actor(),0)!=0) throw new IllegalArgumentException("synchronous Produce with outstanding work");
                a.records().forEach(r->partition(r.partition(),bound));
            } else if(action instanceof QueueProduce a) {
                if(rawPending.containsKey(a.actor()))throw new IllegalArgumentException("native raw request outstanding");
                if(keyedProducers.contains(a.actor()))throw new IllegalArgumentException("manual queued Produce on keyed actor");
                active(declarations,opened,closed,a.actor(),null);
                if(!Set.of(Role.PRODUCER,Role.IDEMPOTENT_PRODUCER,Role.TRANSACTIONAL_PRODUCER).contains(declarations.get(a.actor()).role()) || declarations.get(a.actor()).role()==Role.TRANSACTIONAL_PRODUCER && !transactions.contains(a.actor())) throw new IllegalArgumentException("asynchronous operation requires a native producer in an active transaction if transactional");
                a.records().forEach(r->partition(r.partition(),bound));
                if(pending.merge(a.actor(),a.records().size(),Integer::sum)>256) throw new IllegalArgumentException("too many pending records");
            } else if(action instanceof AwaitAcks a) {
                active(declarations,opened,closed,a.actor(),null);
                if(!Set.of(Role.PRODUCER,Role.IDEMPOTENT_PRODUCER,Role.TRANSACTIONAL_PRODUCER).contains(declarations.get(a.actor()).role()) || declarations.get(a.actor()).role()==Role.TRANSACTIONAL_PRODUCER && !transactions.contains(a.actor())) throw new IllegalArgumentException("asynchronous operation requires a native producer in an active transaction if transactional");
                if(pending.getOrDefault(a.actor(),0)==0) throw new IllegalArgumentException("await without queued Produce");
                pending.remove(a.actor());
            } else if(action instanceof NoAcks a) {
                active(declarations,opened,closed,a.actor(),null);
                if(!Set.of(Role.PRODUCER,Role.IDEMPOTENT_PRODUCER,Role.TRANSACTIONAL_PRODUCER).contains(declarations.get(a.actor()).role()) || declarations.get(a.actor()).role()==Role.TRANSACTIONAL_PRODUCER && !transactions.contains(a.actor())) throw new IllegalArgumentException("asynchronous operation requires a native producer in an active transaction if transactional");
                if(pending.getOrDefault(a.actor(),0)==0) throw new IllegalArgumentException("negative wait without queued Produce");
            } else if(action instanceof AwaitAssignment a) {
                for(var assignment:a.assignments()) active(declarations,opened,closed,assignment.actor(),Role.CONSUMER);
            } else if(action instanceof BindPartition a) {
                active(declarations,opened,closed,a.actor(),Role.CONSUMER);
                if(!bound.add(a.name())) throw new IllegalArgumentException("duplicate partition binding " + a.name());
            } else if(action instanceof CheckConsumerErrors a) {
                active(declarations,opened,closed,a.actor(),Role.CONSUMER);
            } else if(action instanceof AwaitValues a) {
                active(declarations,opened,closed,a.actor(),Role.CONSUMER);
            } else if(action instanceof CheckRevocations a) {
                active(declarations,opened,closed,a.actor(),Role.CONSUMER);
                a.events().forEach(event->event.forEach(p->partition(p,bound)));
            } else if(action instanceof ObserveProducerIdentity a) {
                active(declarations,opened,closed,a.actor(),null);
                if(!Set.of(Role.TRANSACTIONAL_PRODUCER,Role.IDEMPOTENT_PRODUCER).contains(declarations.get(a.actor()).role())) throw new IllegalArgumentException("not an identity-capable native producer");
                if(pending.containsKey(a.actor()) || transactions.contains(a.actor()) || failedTransactions.contains(a.actor())) throw new IllegalArgumentException("producer identity observation requires settled operations");
            } else if(action instanceof BeginTransaction a) {
                transactional(declarations,opened,closed,a.actor());
                if(failedTransactions.contains(a.actor()) || !transactions.add(a.actor())) throw new IllegalArgumentException("nested or unresolved transaction");
            } else if(action instanceof ResolveTransaction a) {
                transactional(declarations,opened,closed,a.actor());
                boolean session=declarations.get(a.actor()).role()==Role.GROUP_TRANSACTION;
                if(pending.containsKey(a.actor()) || !transactions.remove(a.actor()) || session && (a.lastRecord().isPresent() || a.retryCommit() || a.abortMillis()!=0) || !session && a.abortMillis()==0)throw new IllegalArgumentException("invalid transaction resolution lifecycle/policy");
                resolutions.put(id,a);
                if(!session){unsettledResolutions.put(a.actor(),id);failedTransactions.add(a.actor());}
            } else if(action instanceof SettleTransaction a) {
                transactional(declarations,opened,closed,a.actor());
                if(!Objects.equals(unsettledResolutions.remove(a.actor()),a.prior().id()) || !failedTransactions.remove(a.actor()))throw new IllegalArgumentException("settlement requires matching unsettled resolution");
            } else if(action instanceof RecoverTransaction a) {
                var prior=resolutions.get(a.prior().id());var actor=declarations.get(a.actor());var original=declarations.get(a.priorActor());
                if(prior==null || !prior.actor().equals(a.priorActor()) || actor==null || !closed.contains(a.priorActor()) || !opened.add(a.actor()) || !recoveredResolutions.add(a.prior().id()) || actor.role()!=original.role() || !actor.transactionalId().equals(original.transactionalId()) || !actor.group().equals(original.group()) || !actor.inputTopic().equals(original.inputTopic()) || (actor.role()==Role.TRANSACTIONAL_PRODUCER)!=a.record().isPresent())throw new IllegalArgumentException("recovery needs a fresh actor and settled same-identity transaction resolution");
                closed.add(a.actor());
            } else if(action instanceof EndTransaction a) {
                transactional(declarations,opened,closed,a.actor());
                if(declarations.get(a.actor()).role()==Role.GROUP_TRANSACTION && a.retryMillis()!=0) throw new IllegalArgumentException("group transaction end has no application retry");
                if(pending.containsKey(a.actor()) || unsettledResolutions.containsKey(a.actor())) throw new IllegalArgumentException("EndTransaction with pending Produce or conditional settlement");
                if(failedTransactions.contains(a.actor())) {
                    if(a.commit()) throw new IllegalArgumentException("failed commit requires abort or abandonment");
                    failedTransactions.remove(a.actor());
                } else if(!transactions.remove(a.actor())) throw new IllegalArgumentException("EndTransaction without active transaction");
            } else if(action instanceof ProduceAttempt a) {
                if(rawPending.containsKey(a.actor()))throw new IllegalArgumentException("native raw request outstanding");
                if(keyedProducers.contains(a.actor()))throw new IllegalArgumentException("manual Produce attempt on keyed actor");
                producer(declarations,opened,closed,a.actor());
                if(pending.containsKey(a.actor()) || failedTransactions.contains(a.actor()) || declarations.get(a.actor()).role()==Role.TRANSACTIONAL_PRODUCER && !transactions.contains(a.actor())) throw new IllegalArgumentException("Produce attempt without active actor transaction or with outstanding work");
                partition(a.record().partition(),bound);
                var actor=declarations.get(a.actor());
                if(!a.topic().isEmpty() && !Set.of(Role.PRODUCER,Role.IDEMPOTENT_PRODUCER,Role.TRANSACTIONAL_PRODUCER).contains(actor.role())) throw new IllegalArgumentException("explicit topic requires native producer");
                if(a.outcome()==AttemptOutcome.CLIENT_FAILURE && (!(a.record().partition() instanceof Fixed) || actor.producerProfile().isEmpty() || a.timeoutMillis()<=actor.producerProfile().orElseThrow().deliveryMillis())) throw new IllegalArgumentException("client failure requires delivery profile and longer observation deadline");
            } else if(action instanceof FailedCommit a) {
                active(declarations,opened,closed,a.actor(),Role.TRANSACTIONAL_PRODUCER);
                if(pending.containsKey(a.actor()) || !transactions.remove(a.actor()) || !failedTransactions.add(a.actor())) throw new IllegalArgumentException("failed commit without active transaction");
            } else if(action instanceof AbandonTransaction a) {
                active(declarations,opened,closed,a.actor(),Role.TRANSACTIONAL_PRODUCER);
                if(pending.containsKey(a.actor()) || unsettledResolutions.containsKey(a.actor()) || !transactions.remove(a.actor()) && !failedTransactions.remove(a.actor())) throw new IllegalArgumentException("abandonment without active or failed transaction");
                closed.add(a.actor());
            } else if(action instanceof ReadValuesWindow) {
                // independent client, bounded observation window
            } else if(action instanceof WireConnect a) {
                active(declarations,opened,closed,a.actor(),Role.WIRE);
                if(wireRoutes.putIfAbsent(a.actor(),a.partition())!=null) throw new IllegalArgumentException("wire connection already established");
                if(!a.routeTopic().isEmpty() && !a.routeTopic().equals(topic))alternateWireRoutes.add(a.actor());
                wireRouteTopics.put(a.actor(),a.routeTopic().isEmpty()?topic:a.routeTopic());
            } else if(action instanceof WireThrottleProbe a) {
                active(declarations,opened,closed,a.actor(),Role.WIRE);
                if(alternateWireRoutes.contains(a.actor()) || !Objects.equals(wireRoutes.get(a.actor()),a.partition()))throw new IllegalArgumentException("throttle probe requires retained primary-topic route");
            } else if(action instanceof NativeTimedProduce a) {
                if(rawPending.containsKey(a.actor()))throw new IllegalArgumentException("native raw request outstanding");
                active(declarations,opened,closed,a.actor(),Role.IDEMPOTENT_PRODUCER);
                if(pending.containsKey(a.actor()))throw new IllegalArgumentException("timed Produce cannot have queued operations");
            } else if(action instanceof WireAcksProduce a) {
                active(declarations,opened,closed,a.actor(),Role.WIRE);
                if(a.mode()==AcksMode.RECOVERED?wireRoutes.containsKey(a.actor()):!routedTo(a.actor(),wireRoutes,wireRouteTopics,a.topic().resolve(topic),a.partition()))throw new IllegalArgumentException("acknowledgment probe requires its declared route");
            } else if(action instanceof WireBatchProduce a) {
                active(declarations,opened,closed,a.actor(),Role.WIRE);
                if(!wireRoutes.containsKey(a.actor()))throw new IllegalArgumentException("batched Produce requires retained route");
            } else if(action instanceof WireProduce a) {
                active(declarations,opened,closed,a.actor(),Role.WIRE);
                if(!routedTo(a.actor(),wireRoutes,wireRouteTopics,a.topic().resolve(topic),a.partition())) throw new IllegalArgumentException("wire Produce requires a connection to the declared partition leader");
            } else if(action instanceof WirePartitionRead a) {
                active(declarations,opened,closed,a.actor(),Role.WIRE);
                if(!routedTo(a.actor(),wireRoutes,wireRouteTopics,a.topic().resolve(topic),a.partition())) throw new IllegalArgumentException("wire read requires declared route");
                if(a.version()==13 && (!(planById.get(a.metadata().orElseThrow().id()) instanceof WireMetadata m) || !m.topic().equals(a.topic().resolve(topic)) || m.version()<10 || m.expectedTopicError()!=0 || m.partitions().stream().noneMatch(x->x.partition()==a.partition() && x.error()==0)))throw new IllegalArgumentException("Fetch requires preceding successful Metadata identity of the addressed topic");
            } else if(action instanceof GroupExchange a) {
                if((memberPending.containsKey(a.actor()) || offsetPending.containsKey(a.actor())))throw new IllegalArgumentException("group connection has outstanding member request");
                active(declarations,opened,closed,a.actor(),Role.CLASSIC_GROUP_WIRE);
                if(a.operation()==GroupOperation.DISCOVER) groupConnections.add(a.actor());
                else {
                    if(!groupConnections.contains(a.actor())) throw new IllegalArgumentException("group operation before discovery");
                    switch(a.operation()) {
                        case JOIN_PHASE_ONE -> { if(!groupMembers.add(a.actor())) throw new IllegalArgumentException("member already issued"); }
                        case JOIN, JOIN_STABLE -> {
                            if(!groupMembers.contains(a.actor()) && (a.operation()!=GroupOperation.JOIN || a.expectedError()==0)) throw new IllegalArgumentException("successful join before member identity");
                            if(a.expectedError()==0) joinedMembers.add(a.actor());
                        }
                        case SYNC, SYNC_OR_REJOIN, HEARTBEAT, LEAVE -> {
                            if(!joinedMembers.contains(a.actor())) throw new IllegalArgumentException("group operation before successful join");
                            if(a.operation()==GroupOperation.LEAVE && a.expectedError()==0) { joinedMembers.remove(a.actor()); groupMembers.remove(a.actor()); }
                        }
                        case COMMIT -> { if(!a.memberless() && !joinedMembers.contains(a.actor())) throw new IllegalArgumentException("member commit before successful join"); }
                        case FETCH -> { }
                        default -> throw new IllegalArgumentException("unknown group operation");
                    }
                }
            } else if(action instanceof PartitionedOffsetCommit || action instanceof PartitionedOffsetFetch) {
                var actor=action instanceof PartitionedOffsetCommit c?c.actor():((PartitionedOffsetFetch) action).actor();
                if((memberPending.containsKey(actor) || offsetPending.containsKey(actor)))throw new IllegalArgumentException("group connection has outstanding member request");
                active(declarations,opened,closed,actor,Role.CLASSIC_GROUP_WIRE);
                if(!groupConnections.contains(actor)) throw new IllegalArgumentException("partitioned offset request before discovery");
            } else if(action instanceof SeedRecord || action instanceof FinalizedFeature) {
                // independent bounded native client operation
            } else if(action instanceof ProcessOne a) {
                active(declarations,opened,closed,a.actor(),Role.GROUP_TRANSACTION);
                if(!transactions.contains(a.actor())) throw new IllegalArgumentException("process outside group transaction");
            } else if(action instanceof StageTransactionalOffset a) {
                active(declarations,opened,closed,a.transactionActor(),Role.CLASSIC_TRANSACTION_WIRE);
                active(declarations,opened,closed,a.groupActor(),Role.CLASSIC_GROUP_WIRE);
                if(!txnIdentities.contains(a.transactionActor()) || !joinedMembers.contains(a.groupActor()))throw new IllegalArgumentException("stage offset requires initialized transaction and joined group");
            } else if(action instanceof StableOffsetFetch a) {
                if((memberPending.containsKey(a.actor()) || offsetPending.containsKey(a.actor())))throw new IllegalArgumentException("group connection has outstanding member request");
                active(declarations,opened,closed,a.actor(),Role.CLASSIC_GROUP_WIRE);
                if(!groupConnections.contains(a.actor()))throw new IllegalArgumentException("stable offset fetch before discovery");
            } else if(action instanceof TransactionExchange a) {
                active(declarations,opened,closed,a.actor(),Role.CLASSIC_TRANSACTION_WIRE);
                if(initPending.containsKey(a.actor())||completedInits.containsKey(a.actor())&&!completedInits.get(a.actor()).requireSuccess())throw new IllegalArgumentException("transaction actor has an outstanding or conditional init");
                if(a.operation()==TransactionOperation.INIT&&completedInits.containsKey(a.actor()))throw new IllegalArgumentException("cannot replace a bound overlapping init identity");
                switch(a.operation()) {
                    case DISCOVER -> { if(!txnConnections.add(a.actor())) throw new IllegalArgumentException("transaction route already opened"); }
                    case INIT -> {
                        if(!txnConnections.contains(a.actor()) || a.requireNewIdentity() && !txnIdentities.contains(a.actor())) throw new IllegalArgumentException("init before route or no previous identity");
                        txnIdentities.add(a.actor()); txnEnrolled.remove(a.actor());
                    }
                    case ENROL -> { if(!txnIdentities.contains(a.actor())) throw new IllegalArgumentException("enrol before init"); txnEnrolled.add(a.actor()); }
                    case PRODUCE -> { if(!txnEnrolled.contains(a.actor())) throw new IllegalArgumentException("produce before enrolment"); }
                    case END -> {
                        if(!txnIdentities.contains(a.actor())) throw new IllegalArgumentException("EndTxn before init");
                        if(a.outcome()==WireOutcome.EXACT && a.errorCode()==0) txnEnrolled.remove(a.actor());
                    }
                }
            } else if(action instanceof NoCommittedRecords) {
                // bounded observation by an independent reader
            } else if(action instanceof Readback || action instanceof ReadTopics) {
                if(action instanceof Readback r && r.records().isEmpty()) throw new IllegalArgumentException("a readback in a plan states the prefix it expects");
                // independent bounded client read, no mutation to the named actor lifetimes
            } else if(action instanceof WaitInterval) {
                // A bounded control-lane interval changes no actor lifecycle.
            } else if(action instanceof Checkpoint a) {
                if(!checkpoints.add(a.name())) throw new IllegalArgumentException("duplicate checkpoint " + a.name());
            } else throw new IllegalArgumentException("unknown actor action");
        }
        if(!checkpoints.containsAll(interventionCheckpoints)) throw new IllegalArgumentException("intervention must name a declared checkpoint");
        if(!initPending.isEmpty() || completedInits.entrySet().stream().anyMatch(e->!e.getValue().requireSuccess()&&!probedInits.contains(e.getKey())))throw new IllegalArgumentException("unjoined or unprobed init");
        if(!memberPending.isEmpty() || !offsetPending.isEmpty() || !rawPending.isEmpty() || !rawChecked.equals(rawCompleted.keySet()))throw new IllegalArgumentException("all outstanding requests must be joined and raw connection verdicts checked");
        if(!external.isEmpty())throw new IllegalArgumentException("external actor must finish explicitly");
        if(!closed.equals(declarations.keySet()) || !pending.isEmpty() || !polling.isEmpty() || !transactions.isEmpty() || !failedTransactions.isEmpty()) throw new IllegalArgumentException("every actor must open and close and every queued operation must complete");
    }
    /** The actions in execution order, without their identities. */
    public List<Action> operations() { return actions.stream().map(PlannedAction::action).toList(); }
    /** The action a reference names, if the plan has it. */
    public Optional<Action> find(ActionRef ref) { return actions.stream().filter(p->p.id().equals(ref.id())).map(PlannedAction::action).findFirst(); }
    /** The action a reference names; a reference that does not resolve is an error in the plan or the definition that holds it. */
    public Action resolve(ActionRef ref) { return find(ref).orElseThrow(()->new IllegalArgumentException("unknown action '"+ref+"'")); }
    /** The one-based execution position of an action: derived, used only where an executor needs an index, never an identity. */
    public int ordinal(ActionId id) {
        for(int i=0;i<actions.size();i++) if(actions.get(i).id().equals(id)) return i+1;
        throw new IllegalArgumentException("unknown action '"+id+"'");
    }
    /** The actions by id, in execution order. */
    public LinkedHashMap<ActionId,Action> index() { var all=new LinkedHashMap<ActionId,Action>(); for(var p:actions) all.put(p.id(),p.action()); return all; }
    public List<ActionId> ids() { return actions.stream().map(PlannedAction::id).toList(); }
    public List<String> checkpoints() { return operations().stream().filter(Checkpoint.class::isInstance).map(Checkpoint.class::cast).map(Checkpoint::name).toList(); }
    /** A live actor checkpoint is not proof of globally quiescent Kafka traffic. */
    public void validateAgainst(List<Step> steps, int partitionCount) {
        if(actors.stream().anyMatch(a->a.role()==Role.EXTERNAL_NATIVE) && (partitionCount!=1 || initiallyAbsentPartitions!=0 || operations().stream().anyMatch(a->a instanceof TopicAdmin x && x.kind()==TopicAdminKind.EXPAND)))throw new IllegalArgumentException("external native text profile requires a stable, existing single-partition topic");
        Map<String,Boolean> quiet = new HashMap<>();
        Set<String> consumers = new HashSet<>(), outstanding = new HashSet<>();
        int keyedPartitionLimit=partitionCount;
        for (Action action:operations()) {
            if(action instanceof StartTransactionInit a)outstanding.add(a.actor());
            else if(action instanceof AwaitTransactionInit a)outstanding.remove(a.actor());
            else if(action instanceof OffsetRequest a && a.mode()==OffsetMode.START_COMMIT)outstanding.add(a.actor());
            else if(action instanceof OffsetRequest a && a.mode()==OffsetMode.DEPART)outstanding.remove(a.actor());
            else if(action instanceof MemberRequest a && a.outstanding()) outstanding.add(a.actor());
            else if(action instanceof AwaitMemberRequest a) outstanding.remove(a.actor());
            else if(action instanceof StartRawProduce a) outstanding.add(a.actor());
            else if(action instanceof AwaitRawProduce a) outstanding.remove(a.actor());
            else if(action instanceof ExternalOpen a) outstanding.add(a.actor());
            else if(action instanceof ExternalFinish a) outstanding.remove(a.actor());
            else if(action instanceof Open a && actors.stream().anyMatch(x->x.id().equals(a.actor()) && (x.role()==Role.CONSUMER || x.role()==Role.GROUP_TRANSACTION || x.role()==Role.SUBSCRIBED_CONSUMER))) consumers.add(a.actor());
            else if(action instanceof OpenAbandonablePoll a) consumers.add(a.actor());
            else if(action instanceof ResetAbandonablePoll a) consumers.remove(a.actor());
            else if(action instanceof OpenSubscription a) consumers.add(a.actor());
            else if(action instanceof OpenDiscovery a && actors.stream().anyMatch(x->x.id().equals(a.actor()) && x.role()==Role.SUBSCRIBED_CONSUMER)) consumers.add(a.actor());
            else if(action instanceof OpenDirectConsumer a) consumers.add(a.actor());
            else if(action instanceof OpenGroupConsumer a) consumers.add(a.actor());
            else if(action instanceof StartPollWindow a) consumers.add(a.actor());
            else if(action instanceof JoinPollWindow a) { /* subscription remains open; native background traffic may continue */ }
            else if(action instanceof Close a) consumers.remove(a.actor());
            else if(action instanceof MetadataPipeline a && a.mode()==PipelineMode.SEND) outstanding.add(a.actor());
            else if(action instanceof MetadataPipeline a && a.mode()==PipelineMode.DRAIN) outstanding.remove(a.actor());
            else if(action instanceof QueueProduce a) outstanding.add(a.actor());
            else if(action instanceof AwaitAcks a) outstanding.remove(a.actor());
            else if(action instanceof Checkpoint a) quiet.put(a.name(), consumers.isEmpty() && outstanding.isEmpty());
            if(action instanceof TopicAdmin a && a.kind()==TopicAdminKind.EXPAND && !a.validateOnly())for(var r:a.resources())if(r.topic().equals(topic) && r.expectedError()==0)keyedPartitionLimit=Math.max(keyedPartitionLimit,r.partitions());
            if(action instanceof ProduceKeyed a && a.partitionLimit()!=keyedPartitionLimit)throw new IllegalArgumentException("keyed partition limit must match declared layout");
            if(action instanceof SetFetchPaused a && a.partitions().stream().anyMatch(p->p>=partitionCount))throw new IllegalArgumentException("paused partition outside topic");
            if(action instanceof PollRecords a && a.records().stream().anyMatch(r->r.partition()>=partitionCount)) throw new IllegalArgumentException("poll partition outside topic");
            if(action instanceof OpenDirectConsumer a && a.partitions().stream().anyMatch(p->p.partition()>=partitionCount)) throw new IllegalArgumentException("direct consumer partition outside topic");
            if(action instanceof NativeListOffset a && a.partition()>=partitionCount) throw new IllegalArgumentException("ListOffsets partition outside topic");
            if(action instanceof BatchOffsetFetch a && a.partition()>=partitionCount) throw new IllegalArgumentException("batch offset partition outside topic");
            if(action instanceof PartitionedOffsetCommit a && a.checks().stream().anyMatch(c->c.partition()>=partitionCount) || action instanceof PartitionedOffsetFetch f && f.checks().stream().anyMatch(c->c.partition()>=partitionCount)) throw new IllegalArgumentException("partitioned offset partition outside topic");
            if(action instanceof CaptureLeaderEpoch a && a.partition()>=partitionCount || action instanceof EpochEndOffset x && x.partition()>=partitionCount)throw new IllegalArgumentException("epoch partition outside topic");
            if(action instanceof WireListOffset a && a.topic().isPrimary() && a.partition()>=partitionCount) throw new IllegalArgumentException("ListOffsets partition outside topic");
            if(action instanceof ProduceAttempt a && a.topic().isEmpty()) checkPartition(a.record().partition(),partitionCount);
            if(action instanceof StartRawProduce a && a.partition()>=partitionCount)throw new IllegalArgumentException("raw Produce partition outside topic");
            if(action instanceof WireAcksProduce a && a.topic().isPrimary() && a.partition()>=partitionCount)throw new IllegalArgumentException("acknowledgment partition outside topic");
            if(action instanceof ResolveTransaction a) a.lastRecord().ifPresent(r->checkPartition(r.partition(),partitionCount));
            if(action instanceof RecoverTransaction a) a.record().ifPresent(r->checkPartition(r.partition(),partitionCount));
            if(action instanceof ReadValuesWindow a && a.topic().isEmpty() && a.partition()>=partitionCount) throw new IllegalArgumentException("read partition outside topic");
            if(action instanceof Produce a && a.topic().isPrimary()) a.records().forEach(r->checkPartition(r.partition(),partitionCount));
            if(action instanceof QueueProduce a) a.records().forEach(r->checkPartition(r.partition(),partitionCount));
            if(action instanceof CheckRevocations a) a.events().forEach(e->e.forEach(p->checkPartition(p,partitionCount)));
            if(action instanceof AwaitAssignment a && a.partitions().stream().anyMatch(p->p>=partitionCount)) throw new IllegalArgumentException("assignment partition outside topic");
            if(action instanceof WireThrottleProbe a && a.partition()>=partitionCount || action instanceof NativeTimedProduce b && b.partition()>=partitionCount)throw new IllegalArgumentException("timed operation partition outside topic");
            if(action instanceof WireConnect a && (a.routeTopic().isEmpty() || a.routeTopic().equals(topic)) && a.partition()>=partitionCount) throw new IllegalArgumentException("wire route partition outside topic");
            if(action instanceof WirePartitionRead a && a.topic().isPrimary() && a.partition()>=partitionCount) throw new IllegalArgumentException("wire read partition outside topic");
            if(action instanceof WireProduce a && a.topic().isPrimary() && a.partition()>=partitionCount) throw new IllegalArgumentException("wire Produce partition outside topic");
            if(action instanceof NoCommittedRecords a && a.topic().isPrimary() && a.partition()>=partitionCount) throw new IllegalArgumentException("negative read partition outside topic");
            if(action instanceof Readback a && a.records().stream().anyMatch(r->r.partition()>=partitionCount)) throw new IllegalArgumentException("readback partition outside topic");
        }
        boolean running=false, quiescent=false, live=false;
        for(Step step:steps) {
            if(step instanceof Step.Parallel || step instanceof Step.Conditional || step instanceof Step.Repeat) throw new IllegalArgumentException("actor v1 uses linear scenario steps");
            if(step instanceof Step.StartWorkload) running=true;
            else if(step instanceof Step.AwaitWorkload) running=false;
            else if(step instanceof Step.AwaitWorkloadCheckpoint c) {
                quiescent=Boolean.TRUE.equals(quiet.get(c.name())); live=c.mode()==Step.CheckpointMode.LIVE_CONTROL_LANE;
                if(live && (quiescent || !quiet.containsKey(c.name()))) throw new IllegalArgumentException("live checkpoint needs an active background actor or outstanding operation");
            } else if(step instanceof Step.ResumeWorkload) { quiescent=false; live=false; }
            else if(running && !quiescent) {
                if(step instanceof Step.Inject inject) {
                    if(!live || !inject.liveScoped()) throw new IllegalArgumentException("live arming requires an explicit live checkpoint and a scoped request selector");
                } else if(step instanceof Step.PrepareObservation prepare) {
                    var selector=prepare.selector();
                    if(!live || selector.group().isEmpty() && selector.topic().isEmpty() || selector.includePending()) throw new IllegalArgumentException("live observation requires a scoped future-request selector");
                } else if(step instanceof Step.Mutate m && (!live || m.timing()!=Step.MutationTiming.DURING_WORKLOAD)) throw new IllegalArgumentException("cannot mutate at a live actor boundary without explicit timing");
            }
        }
    }
    /** The topic an action addresses in this plan: its own named topic, or the primary topic of the workload. */
    public String topicOf(TopicRef ref) { return ref.resolve(topic); }
    private static boolean routedTo(String actor,Map<String,Integer> routes,Map<String,String> routeTopics,String addressed,int partition) {
        return Objects.equals(routes.get(actor),partition) && addressed.equals(routeTopics.get(actor));
    }
    private static void checkPartition(Partition p,int count) {
        if(p instanceof Fixed f && f.partition()>=count) throw new IllegalArgumentException("partition outside topic");
    }
    /** Partition address bound, not evidence that the topic already exists. */
    public int partitionCount(List<studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec> topics){
        var matches=topics.stream().filter(t->t.name().equals(topic)).toList();
        if(initiallyAbsentPartitions!=0){if(!matches.isEmpty())throw new IllegalArgumentException("future primary topic is initially provisioned");return initiallyAbsentPartitions;}
        if(matches.size()!=1)throw new IllegalArgumentException("actor output topic missing or ambiguous");return matches.get(0).partitions();
    }
    public boolean requiresTopicLifecycle(){return initiallyAbsentPartitions!=0 || operations().stream().anyMatch(a->a instanceof OpenDiscovery || a instanceof AwaitDiscovery || a instanceof WaitInterval || a instanceof WireMetadata m && m.allowAutoCreation() || a instanceof PollRecords p && p.unorderedValues() || a instanceof PollNative p && p.mode()==PollMode.EMPTY_CALL);}
    public void validateTopics(List<studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec> topics) {
        var counts=new HashMap<String,Integer>(); topics.forEach(t->counts.put(t.name(),t.partitions()));
        int primary=partitionCount(topics); counts.put(topic,primary);
        for(var a:actors) if(a.role()==Role.GROUP_TRANSACTION && (a.inputTopic().equals(topic) || counts.getOrDefault(a.inputTopic(),0)!=1)) throw new IllegalArgumentException("group transaction input must be a distinct declared topic");
        Set<String> probeTopics=new HashSet<>();
        for(var a:operations()) {
            if(a instanceof ProtocolProbePair p && (counts.getOrDefault(p.plainTopic(),0)!=1 || counts.getOrDefault(p.taggedTopic(),0)!=1 || !probeTopics.add(p.plainTopic()) || !probeTopics.add(p.taggedTopic())))throw new IllegalArgumentException("each protocol probe leg requires its own declared single-partition topic");
            if(a instanceof ScopedTopicExchange x && x.values().keySet().stream().anyMatch(t->counts.getOrDefault(t,0)!=1))throw new IllegalArgumentException("scoped topic exchange requires declared single-partition topics");
            if(a instanceof ShareCoordinatorLookup s && s.key().partition()>=counts.getOrDefault(s.key().topic(),0))throw new IllegalArgumentException("share partition outside declared topic");
            if(a instanceof MetadataPipeline p && p.topics().stream().anyMatch(t->!counts.containsKey(t)))throw new IllegalArgumentException("pipeline topic not declared");
            if(a instanceof WireConnect c && !c.routeTopic().isEmpty() && c.partition()>=counts.getOrDefault(c.routeTopic(),0))throw new IllegalArgumentException("wire route outside declared topic");
            if(a instanceof WireBatchProduce b && b.entities().stream().anyMatch(e->e.partition().partition()>=counts.getOrDefault(e.partition().topic(),0)))throw new IllegalArgumentException("batched Produce entity outside declared topic");
            if(a instanceof OpenSubscription o && o.topics().stream().anyMatch(t->!counts.containsKey(t)))throw new IllegalArgumentException("subscription topic not declared");
            if(a instanceof PollTopicRecords r && r.records().stream().anyMatch(x->x.partition()>=counts.getOrDefault(x.topic(),0)))throw new IllegalArgumentException("topic poll partition outside declared topics");
            if(a instanceof SeedRecord s && s.partition()>=counts.getOrDefault(s.topic(),0)) throw new IllegalArgumentException("seed partition outside declared topics");
            if(a instanceof ProduceAttempt p && !p.topic().isEmpty() && ((Fixed)p.record().partition()).partition()>=counts.getOrDefault(p.topic(),0)) throw new IllegalArgumentException("Produce partition outside declared topic");
            if(a instanceof ReadValuesWindow r && !r.topic().isEmpty() && r.partition()>=counts.getOrDefault(r.topic(),0)) throw new IllegalArgumentException("read partition outside declared topic");
            if(a instanceof Produce p && !p.topic().isPrimary()) { named(counts,p.topic()); for(var r:p.records()) { if(!(r.partition() instanceof Fixed f)) throw new IllegalArgumentException("a bound partition names a partition of the primary topic, not of "+p.topic().name()); if(f.partition()>=counts.get(p.topic().name())) throw new IllegalArgumentException("Produce partition outside declared topic "+p.topic().name()); } }
            if(a instanceof WireProduce w && !w.topic().isPrimary()) { named(counts,w.topic()); if(w.partition()>=counts.get(w.topic().name())) throw new IllegalArgumentException("wire Produce partition outside declared topic "+w.topic().name()); }
            if(a instanceof WireAcksProduce w && !w.topic().isPrimary()) { named(counts,w.topic()); if(w.partition()>=counts.get(w.topic().name())) throw new IllegalArgumentException("acknowledgment partition outside declared topic "+w.topic().name()); }
            if(a instanceof WireListOffset w && !w.topic().isPrimary()) { named(counts,w.topic()); if(w.partition()>=counts.get(w.topic().name())) throw new IllegalArgumentException("ListOffsets partition outside declared topic "+w.topic().name()); }
            if(a instanceof WirePartitionRead w && !w.topic().isPrimary()) { named(counts,w.topic()); if(w.partition()>=counts.get(w.topic().name())) throw new IllegalArgumentException("wire read partition outside declared topic "+w.topic().name()); }
            if(a instanceof NoCommittedRecords n && !n.topic().isPrimary()) { named(counts,n.topic()); if(n.partition()>=counts.get(n.topic().name())) throw new IllegalArgumentException("negative read partition outside declared topic "+n.topic().name()); }
            if(a instanceof ReadTopics r) for(var t:r.topics()) if(t.records().stream().anyMatch(rec->rec.partition()>=counts.getOrDefault(t.topic(),0)))throw new IllegalArgumentException("readback partition outside declared topic");
        }
    }
    /** A named reference must be a declared topic other than the primary one, which has the single spelling {@code TopicRef.primary()}. */
    private void named(Map<String,Integer> counts,TopicRef ref) {
        var name=ref.name();
        if(name.equals(topic)) throw new IllegalArgumentException("topic "+name+" is the primary topic: address it with TopicRef.primary()");
        if(!counts.containsKey(name)) throw new IllegalArgumentException("addressed topic not declared by the cluster: "+name);
    }
    /** Whether any action addresses a topic other than the primary one (derives {@code scenario.topic-addressing.v1}). */
    public boolean addressesNamedTopics() {
        return operations().stream().anyMatch(a->a instanceof Produce p1 && !p1.topic().isPrimary() || a instanceof WireProduce p2 && !p2.topic().isPrimary() || a instanceof WireAcksProduce p3 && !p3.topic().isPrimary()
                || a instanceof WireListOffset p4 && !p4.topic().isPrimary() || a instanceof WirePartitionRead p5 && !p5.topic().isPrimary() || a instanceof NoCommittedRecords p6 && !p6.topic().isPrimary());
    }
    public boolean requiresProduceRecoveryProfile() {return actors.stream().anyMatch(a->a.metadataMinAgeMillis()!=0) || operations().stream().anyMatch(a->a instanceof WireProduce w && w.version()==10);}
    public boolean requiresTopicIdFetch() {return operations().stream().anyMatch(a->a instanceof WirePartitionRead r && r.operation()==PartitionReadOperation.FETCH && (r.version()==16 || r.version()==13));}
    public boolean requiresShareCoordinator(){return operations().stream().anyMatch(ShareCoordinatorLookup.class::isInstance);}
    public boolean requiresOverlappingInit(){return operations().stream().anyMatch(a->a instanceof StartTransactionInit || a instanceof AwaitTransactionInit || a instanceof ProbeSupersededTransaction);}
    public boolean requiresOffsetDeparture(){return operations().stream().anyMatch(OffsetRequest.class::isInstance);}
    public boolean requiresTopicIncarnation(){return operations().stream().anyMatch(a->a instanceof WirePartitionRead r && r.version()==13 || a instanceof PollRecords p && p.positionsOnly());}
    public boolean requiresKeyedRecords() {
        return operations().stream().anyMatch(a->a instanceof Produce p && p.records().stream().anyMatch(r->r.key()!=null) || a instanceof QueueProduce q && q.records().stream().anyMatch(r->r.key()!=null) || a instanceof ProduceAttempt p && p.record().key()!=null);
    }
    public boolean requiresConsumerOffsets() {
        return operations().stream().anyMatch(a->a instanceof NativeListOffset n && actors.stream().anyMatch(x->x.id().equals(n.actor()) && x.role()!=Role.MANUAL_GROUP_CONSUMER));
    }
    public boolean requiresManualGroup() {return actors.stream().anyMatch(a->a.role()==Role.MANUAL_GROUP_CONSUMER);}
    public boolean requiresNativeProducer() { return actors.stream().anyMatch(a->a.producerProfile().isPresent()) || operations().stream().anyMatch(a->a instanceof ProduceAttempt p && (!p.topic().isEmpty() || p.outcome()==AttemptOutcome.CLIENT_FAILURE) || a instanceof ReadValuesWindow r && !r.topic().isEmpty()); }
    public boolean requiresNativeConsumer() { return actors.stream().anyMatch(a->a.role()==Role.SUBSCRIBED_CONSUMER) || operations().stream().anyMatch(a->a instanceof CommitConsumed || a instanceof StartPollWindow || a instanceof JoinPollWindow || a instanceof PollNative); }
    public boolean requiresAdminExchange() {return operations().stream().anyMatch(a->a instanceof TopicAdmin x && (x.route()!=AdminRoute.NATIVE || x.validateOnly() || x.kind()==TopicAdminKind.CREATE || x.kind()==TopicAdminKind.DESCRIBE_CONFIG));}
    public boolean requiresNativeAdmin() { return operations().stream().anyMatch(a->a instanceof EstablishRouting || a instanceof CreateTopics || a instanceof TopicAdmin); }
    public boolean requiresWireIdentity() { return operations().stream().anyMatch(a->a instanceof WireInitProducerId); }
    public boolean requiresDirectConsumer() { return actors.stream().anyMatch(a->a.role()==Role.DIRECT_CONSUMER) || operations().stream().anyMatch(a->a instanceof OpenDirectConsumer || a instanceof PollRecords || a instanceof WireListOffset); }
    public boolean requiresExternalIntervention() { return !interventionCheckpoints.isEmpty() || actors.stream().anyMatch(a->!a.instanceId().isEmpty()); }
    public boolean requiresPartitionRecovery() {
        return actors.stream().anyMatch(a->a.compression()!=0) || operations().stream().anyMatch(a->a instanceof WirePartitionRead || a instanceof QueueProduce q && actors.stream().anyMatch(x->x.id().equals(q.actor()) && x.role()==Role.IDEMPOTENT_PRODUCER));
    }
    public boolean requiresTransactionProtocol() { return actors.stream().anyMatch(a->a.role()==Role.GROUP_TRANSACTION) || operations().stream().anyMatch(a->a instanceof SeedRecord || a instanceof ProcessOne || a instanceof FinalizedFeature); }
    public boolean requiresClassicTransactionWire() { return actors.stream().anyMatch(a->a.role()==Role.CLASSIC_TRANSACTION_WIRE) || operations().stream().anyMatch(TransactionExchange.class::isInstance); }
    public boolean requiresTransactionRecovery() {
        Set<String> failed=new HashSet<>();
        for(var action:operations()) {
            if(action instanceof FailedCommit a) { if(a.expectedError().isPresent()) return true; failed.add(a.actor()); }
            if(action instanceof EndTransaction a && !a.commit() && failed.remove(a.actor())) return true;
            if(action instanceof ProduceAttempt a && !a.topic().isEmpty() && actors.stream().anyMatch(x->x.id().equals(a.actor()) && x.role()==Role.TRANSACTIONAL_PRODUCER)) return true;
        }
        return false;
    }
    public boolean requiresOutcomes() { return operations().stream().anyMatch(a->a instanceof ProduceAttempt || a instanceof FailedCommit || a instanceof AbandonTransaction || a instanceof ReadValuesWindow); }
    public boolean requiresGroupWire() {
        return actors.stream().anyMatch(a->a.role()==Role.CLASSIC_GROUP_WIRE) || operations().stream().anyMatch(a->a instanceof GroupExchange || a instanceof AwaitValues v && v.exact());
    }
    public boolean requiresProtocolActors() {
        return actors.stream().anyMatch(a->a.role()==Role.IDEMPOTENT_PRODUCER || a.role()==Role.WIRE)
                || operations().stream().anyMatch(a->a instanceof WireProduce || a instanceof WireConnect);
    }
    public boolean requiresTransactionActors() {
        return actors.stream().anyMatch(a->a.role()==Role.TRANSACTIONAL_PRODUCER || a.role()==Role.GROUP_TRANSACTION)
                || operations().stream().anyMatch(a->a instanceof NoCommittedRecords || a instanceof Produce p && p.timeoutMillis()!=0 || a instanceof Readback r && r.isolation()!=studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_UNCOMMITTED);
    }
    private static void producer(Map<String,Actor> declarations,Set<String> opened,Set<String> closed,String id) {
        active(declarations,opened,closed,id,null);
        if(declarations.get(id).role()==Role.SUBSCRIBED_CONSUMER || declarations.get(id).role()==Role.DIRECT_CONSUMER || declarations.get(id).role()==Role.CONSUMER || declarations.get(id).role()==Role.WIRE || declarations.get(id).role()==Role.CLASSIC_GROUP_WIRE || declarations.get(id).role()==Role.CLASSIC_TRANSACTION_WIRE || declarations.get(id).role()==Role.GROUP_TRANSACTION) throw new IllegalArgumentException("actor is not a producer " + id);
    }
    private static void transactional(Map<String,Actor> declarations,Set<String> opened,Set<String> closed,String id) {
        active(declarations,opened,closed,id,null);
        if(declarations.get(id).role()!=Role.TRANSACTIONAL_PRODUCER && declarations.get(id).role()!=Role.GROUP_TRANSACTION) throw new IllegalArgumentException("not a transactional actor "+id);
    }
    private static void active(Map<String,Actor> declarations,Set<String> opened,Set<String> closed,String id,Role role) {
        Actor actor=declarations.get(id);
        if(actor==null || !opened.contains(id) || closed.contains(id) || role!=null && role!=actor.role()) throw new IllegalArgumentException("inactive or incompatible actor " + id);
    }
    private static void partition(Partition p,Set<String> bound) {
        if(p instanceof Bound b && !bound.contains(b.name())) throw new IllegalArgumentException("unknown partition binding " + b.name());
    }
    private static void name(String value) { if(value==null || !value.matches("[A-Za-z][A-Za-z0-9_-]{0,63}")) throw new IllegalArgumentException("invalid actor plan name " + value); }
    /**
     * Whether {@code version} can be the version of a request at all: a non-negative value of the protocol's int16 field. Which of the
     * versions exist for an API is never decided here; it is the target's to state, and the plan's requirement on it is
     * {@link ExactWireVersions}, judged at preflight (#525, S20).
     */
    private static boolean protocolVersion(int version) { return version>=0 && version<=Short.MAX_VALUE; }
    private static void timeout(int millis) { if(millis<1 || millis>120000) throw new IllegalArgumentException("invalid operation time bound"); }
    private static <T> List<T> nonempty(List<T> values) { var copy=List.copyOf(values); if(copy.isEmpty() || copy.size()>256) throw new IllegalArgumentException("empty or oversized operation list"); return copy; }
}
