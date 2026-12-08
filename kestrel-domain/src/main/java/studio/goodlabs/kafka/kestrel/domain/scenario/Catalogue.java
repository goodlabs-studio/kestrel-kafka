// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.cluster.*;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;

/** Built-in, immutable recipes. Java and remote consumers use the same scenario and workload contract. */
public final class Catalogue {
    public static final String PRODUCE = "produce.after-apply-response-loss-retry";
    public static final String TRANSACTION = "transaction.commit-abort-record-visibility";
    public static final String OFFSET = "consumer.offset-commit-after-apply-timeout";
    public static final String LEADER = "produce.leader-move-retry";
    public static final String DURABILITY = "produce.acknowledged-durability";
    public static final String ROUNDTRIP = "metadata.produce-fetch-roundtrip";
    public static final String DISCOVERY = "consumer.find-group-coordinator";
    public static final String METADATA_ISOLATION = "metadata.late-topic-isolation";
    public static final String TRIGGERED_LEADER = "produce.request-triggered-leader-move";
    public static final String PARTIAL_COMMIT = "consumer.partial-offset-commit";
    public static final String APPLIED_TIMEOUT = "produce.after-apply-timeout-retry";
    private static final RuleId MOVED_LEADER = new RuleId("leader-retry");
    private static final RuleId LOST = new RuleId("lost");
    private static final RuleId COMMIT = new RuleId("commit-timeout");
    private static final List<Fragment.Parameter> RECORD_PARAMETERS = List.of(
            Fragment.Parameter.string("topic", "[A-Za-z][A-Za-z0-9_-]{0,63}", Optional.of("t")),
            Fragment.Parameter.string("prefix", "[A-Za-z0-9_-]{0,32}", Optional.of("")));
    private static final List<Fragment.Parameter> OFFSET_PARAMETERS = List.of(RECORD_PARAMETERS.get(0),
            Fragment.Parameter.string("group", "[A-Za-z][A-Za-z0-9_-]{0,63}", Optional.of("catalogue-group")),
            Fragment.Parameter.integer("offset", 1, 8, Optional.of(2)));

    private static final List<Fragment.Parameter> DISCOVERY_PARAMETERS = List.of(RECORD_PARAMETERS.get(0), OFFSET_PARAMETERS.get(1));
    private static final List<Fragment.Parameter> ISOLATION_PARAMETERS = List.of(RECORD_PARAMETERS.get(0),
            Fragment.Parameter.string("late", "[A-Za-z][A-Za-z0-9_-]{0,63}", Optional.of("late-topic")));
    private static final Set<String> BASELINES = Set.of(DURABILITY, ROUNDTRIP, DISCOVERY, METADATA_ISOLATION, TRIGGERED_LEADER, PARTIAL_COMMIT, APPLIED_TIMEOUT);

    private Catalogue() {}
    /** An immutable catalogue identity; revision is exact, never a floating alias. */
    public record Reference(String id, String revision) {
        public Reference {
            Objects.requireNonNull(id, "id");
            Objects.requireNonNull(revision, "revision");
            if (id.isBlank() || revision.isBlank()) throw new IllegalArgumentException("exact catalogue id and revision required");
        }
    }

    /** Describes the declared workload, not its implementation or qualification status. */
    public enum WorkloadForm { NONE, EXTERNAL, LEGACY_PHASES, ACTOR_PLAN }

    /** Unbound catalogue metadata. Required parameters need not have defaults. */
    public record Descriptor(Reference reference, String description, List<Fragment.Parameter> parameters,
                             WorkloadForm workloadForm) {
        public Descriptor {
            Objects.requireNonNull(reference, "reference");
            Objects.requireNonNull(description, "description");
            parameters = List.copyOf(parameters);
            Objects.requireNonNull(workloadForm, "workloadForm");
        }
    }

    public enum Operation { READY, PRODUCE, COMMIT_TRANSACTION, ABORT_TRANSACTION, COMMIT_OFFSET, COMMIT_OFFSET_EXPECT_TIMEOUT, COMMIT_OFFSET_RETRY, METADATA, METADATA_EXPECT_TOPIC, FIND_GROUP_COORDINATOR, PRODUCE_RECOVER, COMMIT_PARTITIONS, FETCH_COMMITTED_OFFSETS }
    /** UTF-8 value and nullable UTF-8 key, on the named recipe topic. */
    public record RecordInput(int partition, String key, String value) {
        public RecordInput {
            if (partition < 0) throw new IllegalArgumentException("negative partition");
            Objects.requireNonNull(value, "value");
        }
    }
    /** One expected record at its actual Kafka offset, not its index in a visible record list. Null key is distinct from empty. */
    public record ExpectedRecord(int partition, long offset, String key, String value) {
        public ExpectedRecord {
            if (partition < 0 || offset < 0) throw new IllegalArgumentException("negative partition or offset");
            Objects.requireNonNull(value, "value");
        }
    }
    /** Consumer-visible prefix obligation, not authoritative backend evidence or proof of absence after the prefix. */
    public record Readback(ReadIsolation isolation, List<ExpectedRecord> records, boolean useWorkloadClient) {
        public Readback(ReadIsolation isolation, List<ExpectedRecord> records) { this(isolation,records,false); }
        public Readback {
            Objects.requireNonNull(isolation, "isolation");
            if (useWorkloadClient && isolation != ReadIsolation.READ_UNCOMMITTED) throw new IllegalArgumentException("workload client readback is read-uncommitted");
            records = List.copyOf(records);
            if (records.isEmpty()) throw new IllegalArgumentException("readback needs records");
            Map<Integer,Long> last = new HashMap<>();
            for (var record : records) {
                if (record.offset() <= last.getOrDefault(record.partition(), -1L))
                    throw new IllegalArgumentException("readback offsets must increase within a partition");
                last.put(record.partition(), record.offset());
            }
        }
    }
    /** Ordered work before a checkpoint; empty checkpoint means continue; complete after the last phase. readback is a consumer obligation. */
    public record OffsetCheck(int partition, long offset, int errorCode, boolean absent) {
        public OffsetCheck {
            if (partition < 0 || (absent ? offset != -1 || errorCode != 0 : offset < 0))
                throw new IllegalArgumentException("invalid offset check");
        }
    }
    public record Phase(Operation operation, List<RecordInput> records, String checkpoint, Optional<Readback> readback, long offset, String topic, List<OffsetCheck> offsets) {
        public Phase {
            records = List.copyOf(records); offsets = List.copyOf(offsets); Objects.requireNonNull(readback, "readback"); Objects.requireNonNull(topic, "topic");
            boolean batchedOffsets = operation == Operation.COMMIT_PARTITIONS || operation == Operation.FETCH_COMMITTED_OFFSETS;
            if (batchedOffsets != !offsets.isEmpty() || offsets.stream().map(OffsetCheck::partition).distinct().count() != offsets.size())
                throw new IllegalArgumentException("batched offsets must be nonempty and distinct");
            if (operation == Operation.COMMIT_PARTITIONS && offsets.stream().anyMatch(OffsetCheck::absent))
                throw new IllegalArgumentException("cannot commit an absent offset");
            if (!topic.isEmpty() && operation != Operation.METADATA && operation != Operation.METADATA_EXPECT_TOPIC)
                throw new IllegalArgumentException("topic override is only valid for Metadata");
        }
        public Phase(Operation operation, List<RecordInput> records, String checkpoint, Optional<Readback> readback, long offset) {
            this(operation, records, checkpoint, readback, offset, "", List.of());
        }
        public Phase(Operation operation, List<RecordInput> records, String checkpoint, Optional<Readback> readback, long offset, String topic) {
            this(operation,records,checkpoint,readback,offset,topic,List.of());
        }
    }
    public record Entry(String id, String revision, String description, PortableScenario definition,
                        List<Fragment.Parameter> parameters, Map<String,String> arguments,
                        String topic, String group, List<Phase> phases, List<String> instructions, boolean nonIdempotentProducer, Optional<KafkaTarget> maxClientTarget) {
        public Entry(String id, String revision, String description, Scenario scenario,
                     List<Fragment.Parameter> parameters, Map<String,String> arguments, String topic, String group,
                     List<Phase> phases, List<String> instructions, boolean nonIdempotentProducer, Optional<KafkaTarget> maxClientTarget) {
            this(id,revision,description,scenario,parameters,arguments,topic,group,phases,instructions,nonIdempotentProducer,maxClientTarget,Optional.empty());
        }
        public Entry(String id, String revision, String description, Scenario scenario,
                     List<Fragment.Parameter> parameters, Map<String,String> arguments, String topic, String group,
                     List<Phase> phases, List<String> instructions, boolean nonIdempotentProducer,
                     Optional<KafkaTarget> maxClientTarget, Optional<ActorWorkload> actorWorkload) {
            this(id, revision, description, new PortableScenario(scenario, true, actorWorkload), parameters,
                    arguments, topic, group, phases, instructions, nonIdempotentProducer, maxClientTarget);
        }
        public Entry {
            parameters = List.copyOf(parameters); arguments = Map.copyOf(arguments);
            phases = List.copyOf(phases); instructions = List.copyOf(instructions);
            Objects.requireNonNull(maxClientTarget); Objects.requireNonNull(definition);
            if (!definition.externalWorkload()) throw new IllegalArgumentException("catalogue requires an external workload");
            if (definition.actorWorkload().isPresent() && (!phases.isEmpty() || !definition.actorWorkload().orElseThrow().topic().equals(topic)))
                throw new IllegalArgumentException("actor workload must match the recipe topic and replace linear phases");
            if (nonIdempotentProducer && phases.stream().anyMatch(p -> p.operation() == Operation.COMMIT_TRANSACTION || p.operation() == Operation.ABORT_TRANSACTION))
                throw new IllegalArgumentException("transactional producer must be idempotent");
        }
        public Scenario scenario() { return definition.scenario(); }
        public Optional<ActorWorkload> actorWorkload() { return definition.actorWorkload(); }
        public boolean transactionalProducer() {
            return phases.stream().anyMatch(p -> p.operation() == Operation.COMMIT_TRANSACTION || p.operation() == Operation.ABORT_TRANSACTION);
        }
    }
    /** Defaults are complete executable instances, not unbound templates. */
    /** Shared unbound metadata source for both consumer surfaces. No default instantiation. */
    public static List<Descriptor> descriptors() {
        throw new UnsupportedOperationException("proposed catalogue metadata is not implemented");
    }

    public static Descriptor describe(Reference reference) {
        throw new UnsupportedOperationException("proposed catalogue metadata lookup is not implemented");
    }

    public static List<Entry> list() {
        var entries=new java.util.ArrayList<>(List.of(instantiate(PRODUCE,"1",Map.of()), instantiate(PRODUCE,"2",Map.of()),
                instantiate(TRANSACTION,"1",Map.of()), instantiate(PRODUCE,"3",Map.of()),
                instantiate(TRANSACTION,"2",Map.of()), instantiate(OFFSET,"1",Map.of()),
                instantiate(LEADER,"1",Map.of()), instantiate(OFFSET,"2",Map.of()),
                instantiate(PRODUCE,"4",Map.of()), instantiate(DURABILITY,"1",Map.of()),
                instantiate(ROUNDTRIP,"1",Map.of()), instantiate(DISCOVERY,"1",Map.of()),
                instantiate(METADATA_ISOLATION,"1",Map.of()), instantiate(TRIGGERED_LEADER,"1",Map.of()),
                instantiate(PARTIAL_COMMIT,"1",Map.of()), instantiate(APPLIED_TIMEOUT,"1",Map.of()),
                instantiate(ActorCatalogue.COOPERATIVE,"1",Map.of()), instantiate(ActorCatalogue.LEAVE,"1",Map.of()),
                instantiate(ActorCatalogue.PIPELINE,"1",Map.of()),
                instantiate(ActorCatalogue.ABORT_FINALITY,"1",Map.of()), instantiate(ActorCatalogue.LOST_COMMIT,"1",Map.of()),
                instantiate(ActorCatalogue.LOST_ABORT,"1",Map.of()), instantiate(ActorCatalogue.CONCURRENT,"1",Map.of()), instantiate(ActorCatalogue.LOST_ENROL,"1",Map.of()), instantiate(ActorCatalogue.LOST_INIT,"1",Map.of()),
                instantiate(ActorCatalogue.UNAPPLIED_IDEMPOTENT,"1",Map.of()), instantiate(ActorCatalogue.UNAPPLIED_PLAIN,"1",Map.of()),
                instantiate(ActorCatalogue.SHORTFALL,"1",Map.of()), instantiate(ActorCatalogue.DUPLICATE,"1",Map.of())));
        OutcomeCatalogue.IDS.forEach(id->entries.add(instantiate(id,"1",Map.of())));
        GroupWireCatalogue.IDS.forEach(id->entries.add(instantiate(id,"1",Map.of())));
        RawTransactionCatalogue.IDS.forEach(id->entries.add(instantiate(id,"1",Map.of())));
        TransactionProtocolCatalogue.IDS.forEach(id->entries.add(instantiate(id,"1",Map.of())));
        PartitionRecoveryCatalogue.IDS.forEach(id->entries.add(instantiate(id,"1",Map.of())));
        InterventionCatalogue.IDS.forEach(id->entries.add(instantiate(id,"1",Map.of())));
        GroupContinuationCatalogue.IDS.forEach(id->entries.add(instantiate(id,"1",Map.of())));
        LogLifecycleCatalogue.IDS.forEach(id->entries.add(instantiate(id,"1",Map.of())));
        FetchLifetimeCatalogue.IDS.forEach(id->entries.add(instantiate(id,"1",Map.of())));
        entries.add(instantiate(NativeIdentityCatalogue.ID,"1",Map.of()));
        entries.add(instantiate(TransactionalOffsetCatalogue.ID,"1",Map.of()));
        entries.add(instantiate(TransactionExpiryCatalogue.ID,"1",Map.of()));
        AbortableTransactionCatalogue.IDS.forEach(id->entries.add(instantiate(id,"1",Map.of())));
        entries.add(instantiate(TransactionCoordinatorCatalogue.ID,"1",Map.of()));
        entries.add(instantiate(CoordinatorDiscoveryCatalogue.ID,"1",Map.of()));
        entries.add(instantiate(MixedCoordinatorCatalogue.ID,"1",Map.of()));
        entries.add(instantiate(BatchOffsetCatalogue.ID,"1",Map.of()));
        entries.add(instantiate(CoordinatorDirectoryCatalogue.ID,"1",Map.of()));
        FetchLeaderCatalogue.IDS.forEach(id->entries.add(instantiate(id,"1",Map.of())));
        FetchSessionCatalogue.IDS.forEach(id->entries.add(instantiate(id,"1",Map.of())));
        ProducerRoutingContinuationCatalogue.IDS.forEach(id->entries.add(instantiate(id,"1",Map.of())));
        LiveGroupCatalogue.IDS.forEach(id->entries.add(instantiate(id,"1",Map.of())));
        MetadataContinuationCatalogue.IDS.forEach(id->entries.add(instantiate(id,"1",Map.of())));
        RecoveryContinuationCatalogue.IDS.forEach(id->entries.add(instantiate(id,"1",Map.of())));
        NativeProducerCatalogue.IDS.forEach(id->entries.add(instantiate(id,"1",Map.of())));
        NativeConsumerCatalogue.IDS.forEach(id->entries.add(instantiate(id,"1",Map.of())));
        AdminCatalogue.IDS.forEach(id->entries.add(instantiate(id,"1",Map.of())));
        entries.add(instantiate(LeaderEpochCatalogue.ID,"1",Map.of()));
        entries.add(instantiate(MultiTopicCatalogue.DELETE,"1",Map.of()));
        entries.add(instantiate(ControllerCatalogue.ID,"1",Map.of()));
        entries.add(instantiate(GroupCapacityCatalogue.ID,"1",Map.of()));
        entries.add(instantiate(ScopedAuthorizationCatalogue.ID,"1",Map.of()));
        entries.add(instantiate(TaggedProtocolCatalogue.ID,"1",Map.of()));
        entries.add(instantiate(ShareCoordinatorCatalogue.ID,"1",Map.of()));
        entries.add(instantiate(OverlappingInitCatalogue.ID,"1",Map.of()));
        entries.add(instantiate(DepartedCommitCatalogue.ID,"1",Map.of()));
        entries.add(instantiate(TopicIncarnationCatalogue.ID,"1",Map.of()));
        OutstandingRequestCatalogue.IDS.forEach(id->entries.add(instantiate(id,"1",Map.of())));
        ExternalNativeCatalogue.IDS.forEach(id->entries.add(instantiate(id,"1",Map.of())));
        MetadataPipelineCatalogue.IDS.forEach(id->entries.add(instantiate(id,"1",Map.of())));
        AtomicRecoveryCatalogue.IDS.forEach(id->entries.add(instantiate(id,"1",Map.of())));
        BrokerLifecycleCatalogue.IDS.forEach(id->entries.add(instantiate(id,"1",Map.of())));
        OutageCatalogue.IDS.forEach(id->entries.add(instantiate(id,"1",Map.of())));
        ClientRecoveryCatalogue.IDS.forEach(id->entries.add(instantiate(id,"1",Map.of())));
        GroupIsolationCatalogue.IDS.forEach(id->entries.add(instantiate(id,"1",Map.of())));
        FetchContinuityCatalogue.IDS.forEach(id->entries.add(instantiate(id,"1",Map.of())));
        TopicLifecycleCatalogue.IDS.forEach(id->entries.add(instantiate(id,"1",Map.of())));
        AdminExchangeCatalogue.IDS.forEach(id->entries.add(instantiate(id,"1",Map.of())));
        WireIdentityCatalogue.IDS.forEach(id->entries.add(instantiate(id,"1",Map.of())));
        DirectConsumerCatalogue.IDS.forEach(id->entries.add(instantiate(id,"1",Map.of())));
        entries.add(instantiate(PartitionGrowthCatalogue.ID,"1",Map.of()));
        return List.copyOf(entries);
    }
    public static boolean contains(String id, String revision) {
        return (PRODUCE.equals(id) && List.of("1","2","3","4").contains(revision))
                || (TRANSACTION.equals(id) && List.of("1","2").contains(revision))
                || (OFFSET.equals(id) && List.of("1","2").contains(revision))
                || (LEADER.equals(id) && "1".equals(revision)) || (BASELINES.contains(id) && "1".equals(revision)) || ActorCatalogue.contains(id,revision) || "1".equals(revision) && (GroupWireCatalogue.IDS.contains(id) || OutcomeCatalogue.IDS.contains(id) || RawTransactionCatalogue.IDS.contains(id) || TransactionProtocolCatalogue.IDS.contains(id) || PartitionRecoveryCatalogue.IDS.contains(id) || InterventionCatalogue.IDS.contains(id) || LiveGroupCatalogue.IDS.contains(id) || DirectConsumerCatalogue.IDS.contains(id) || WireIdentityCatalogue.IDS.contains(id) || AdminCatalogue.IDS.contains(id) || LeaderEpochCatalogue.ID.equals(id) || MultiTopicCatalogue.DELETE.equals(id) || ControllerCatalogue.ID.equals(id) || GroupCapacityCatalogue.ID.equals(id) || ScopedAuthorizationCatalogue.ID.equals(id) || TaggedProtocolCatalogue.ID.equals(id) || ShareCoordinatorCatalogue.ID.equals(id) || OverlappingInitCatalogue.ID.equals(id) || DepartedCommitCatalogue.ID.equals(id) || TopicIncarnationCatalogue.ID.equals(id) || OutstandingRequestCatalogue.IDS.contains(id) || ExternalNativeCatalogue.IDS.contains(id) || MetadataPipelineCatalogue.IDS.contains(id) || AtomicRecoveryCatalogue.IDS.contains(id) || BrokerLifecycleCatalogue.IDS.contains(id) || PartitionGrowthCatalogue.ID.equals(id) || OutageCatalogue.IDS.contains(id) || ClientRecoveryCatalogue.IDS.contains(id) || GroupIsolationCatalogue.IDS.contains(id) || FetchContinuityCatalogue.IDS.contains(id) || TopicLifecycleCatalogue.IDS.contains(id) || AdminExchangeCatalogue.IDS.contains(id) || NativeConsumerCatalogue.IDS.contains(id) || NativeProducerCatalogue.IDS.contains(id) || RecoveryContinuationCatalogue.IDS.contains(id) || MetadataContinuationCatalogue.IDS.contains(id) || GroupContinuationCatalogue.IDS.contains(id) || ProducerRoutingContinuationCatalogue.IDS.contains(id) || LogLifecycleCatalogue.IDS.contains(id) || FetchSessionCatalogue.IDS.contains(id) || FetchLeaderCatalogue.IDS.contains(id) || FetchLifetimeCatalogue.IDS.contains(id) || NativeIdentityCatalogue.ID.equals(id) || TransactionalOffsetCatalogue.ID.equals(id) || TransactionExpiryCatalogue.ID.equals(id) || AbortableTransactionCatalogue.IDS.contains(id) || TransactionCoordinatorCatalogue.ID.equals(id) || CoordinatorDiscoveryCatalogue.ID.equals(id) || MixedCoordinatorCatalogue.ID.equals(id) || BatchOffsetCatalogue.ID.equals(id) || CoordinatorDirectoryCatalogue.ID.equals(id));
    }
    /** Bind and validate all parameters before constructing topology, steps, assertions or workload. No provisioning. */
    public static Entry instantiate(String id, String revision, Map<String,String> arguments) {
        if (!contains(id,revision)) throw new IllegalArgumentException("unknown catalogue id or revision");
        if (ControllerCatalogue.ID.equals(id)) return ControllerCatalogue.instantiate(id,arguments);
        if (ScopedAuthorizationCatalogue.ID.equals(id)) return ScopedAuthorizationCatalogue.instantiate(arguments);
        if (TaggedProtocolCatalogue.ID.equals(id)) return TaggedProtocolCatalogue.instantiate(arguments);
        if (ShareCoordinatorCatalogue.ID.equals(id)) return ShareCoordinatorCatalogue.instantiate(arguments);
        if (OverlappingInitCatalogue.ID.equals(id)) return OverlappingInitCatalogue.instantiate(arguments);
        if (DepartedCommitCatalogue.ID.equals(id)) return DepartedCommitCatalogue.instantiate(arguments);
        if (TopicIncarnationCatalogue.ID.equals(id)) return TopicIncarnationCatalogue.instantiate(arguments);
        if (OutstandingRequestCatalogue.IDS.contains(id)) return OutstandingRequestCatalogue.instantiate(id,arguments);
        if (GroupCapacityCatalogue.ID.equals(id)) return GroupCapacityCatalogue.instantiate(id,arguments);
        if (ExternalNativeCatalogue.IDS.contains(id)) return ExternalNativeCatalogue.instantiate(id,arguments);
        if (MetadataPipelineCatalogue.IDS.contains(id)) return MetadataPipelineCatalogue.instantiate(id,arguments);
        if (AtomicRecoveryCatalogue.IDS.contains(id)) return AtomicRecoveryCatalogue.instantiate(id,arguments);
        if (PartitionGrowthCatalogue.ID.equals(id)) return PartitionGrowthCatalogue.instantiate(id,arguments);
        if (BrokerLifecycleCatalogue.IDS.contains(id)) return BrokerLifecycleCatalogue.instantiate(id,arguments);
        if (OutageCatalogue.IDS.contains(id)) return OutageCatalogue.instantiate(id,arguments);
        if (ClientRecoveryCatalogue.IDS.contains(id)) return ClientRecoveryCatalogue.instantiate(id,arguments);
        if (GroupIsolationCatalogue.IDS.contains(id)) return GroupIsolationCatalogue.instantiate(id,arguments);
        if (ActorCatalogue.contains(id,revision)) return ActorCatalogue.instantiate(id,arguments);
        if (OutcomeCatalogue.IDS.contains(id)) return OutcomeCatalogue.instantiate(id,arguments);
        if (GroupWireCatalogue.IDS.contains(id)) return GroupWireCatalogue.instantiate(id,arguments);
        if (RawTransactionCatalogue.IDS.contains(id)) return RawTransactionCatalogue.instantiate(id,arguments);
        if (InterventionCatalogue.IDS.contains(id)) return InterventionCatalogue.instantiate(id,arguments);
        if (GroupContinuationCatalogue.IDS.contains(id)) return GroupContinuationCatalogue.instantiate(id,arguments);
        if (LogLifecycleCatalogue.IDS.contains(id)) return LogLifecycleCatalogue.instantiate(id,arguments);
        if (MixedCoordinatorCatalogue.ID.equals(id)) return MixedCoordinatorCatalogue.instantiate(id,arguments);
        if (CoordinatorDirectoryCatalogue.ID.equals(id)) return CoordinatorDirectoryCatalogue.instantiate(id,arguments);
        if (BatchOffsetCatalogue.ID.equals(id)) return BatchOffsetCatalogue.instantiate(id,arguments);
        if (CoordinatorDiscoveryCatalogue.ID.equals(id)) return CoordinatorDiscoveryCatalogue.instantiate(id,arguments);
        if (TransactionCoordinatorCatalogue.ID.equals(id)) return TransactionCoordinatorCatalogue.instantiate(id,arguments);
        if (AbortableTransactionCatalogue.IDS.contains(id)) return AbortableTransactionCatalogue.instantiate(id,arguments);
        if (TransactionExpiryCatalogue.ID.equals(id)) return TransactionExpiryCatalogue.instantiate(id,arguments);
        if (TransactionalOffsetCatalogue.ID.equals(id)) return TransactionalOffsetCatalogue.instantiate(id,arguments);
        if (NativeIdentityCatalogue.ID.equals(id)) return NativeIdentityCatalogue.instantiate(id,arguments);
        if (FetchLifetimeCatalogue.IDS.contains(id)) return FetchLifetimeCatalogue.instantiate(id,arguments);
        if (FetchLeaderCatalogue.IDS.contains(id)) return FetchLeaderCatalogue.instantiate(id,arguments);
        if (FetchSessionCatalogue.IDS.contains(id)) return FetchSessionCatalogue.instantiate(id,arguments);
        if (ProducerRoutingContinuationCatalogue.IDS.contains(id)) return ProducerRoutingContinuationCatalogue.instantiate(id,arguments);
        if (LiveGroupCatalogue.IDS.contains(id)) return LiveGroupCatalogue.instantiate(id,arguments);
        if (MetadataContinuationCatalogue.IDS.contains(id)) return MetadataContinuationCatalogue.instantiate(id,arguments);
        if (RecoveryContinuationCatalogue.IDS.contains(id)) return RecoveryContinuationCatalogue.instantiate(id,arguments);
        if (NativeProducerCatalogue.IDS.contains(id)) return NativeProducerCatalogue.instantiate(id,arguments);
        if (NativeConsumerCatalogue.IDS.contains(id)) return NativeConsumerCatalogue.instantiate(id,arguments);
        if (AdminCatalogue.IDS.contains(id)) return AdminCatalogue.instantiate(id,arguments);
        if (LeaderEpochCatalogue.ID.equals(id)) return LeaderEpochCatalogue.instantiate(id,arguments);
        if (MultiTopicCatalogue.DELETE.equals(id)) return MultiTopicCatalogue.instantiate(id,arguments);
        if (FetchContinuityCatalogue.IDS.contains(id)) return FetchContinuityCatalogue.instantiate(id,arguments);
        if (TopicLifecycleCatalogue.IDS.contains(id)) return TopicLifecycleCatalogue.instantiate(id,arguments);
        if (AdminExchangeCatalogue.IDS.contains(id)) return AdminExchangeCatalogue.instantiate(id,arguments);
        if (WireIdentityCatalogue.IDS.contains(id)) return WireIdentityCatalogue.instantiate(id,arguments);
        if (DirectConsumerCatalogue.IDS.contains(id)) return DirectConsumerCatalogue.instantiate(id,arguments);
        if (PartitionRecoveryCatalogue.IDS.contains(id)) return PartitionRecoveryCatalogue.instantiate(id,arguments);
        if (TransactionProtocolCatalogue.IDS.contains(id)) return TransactionProtocolCatalogue.instantiate(id,arguments);
        var params = (DISCOVERY.equals(id) || PARTIAL_COMMIT.equals(id)) ? DISCOVERY_PARAMETERS : METADATA_ISOLATION.equals(id) ? ISOLATION_PARAMETERS :
                BASELINES.contains(id) ? RECORD_PARAMETERS : OFFSET.equals(id) ? OFFSET_PARAMETERS : (PRODUCE.equals(id) && List.of("3","4").contains(revision)
                || TRANSACTION.equals(id) && "2".equals(revision) || LEADER.equals(id)) ? RECORD_PARAMETERS : List.<Fragment.Parameter>of();
        var binding = Fragment.binding(params, arguments);
        Map<String,String> bound = new TreeMap<>();
        params.forEach(p -> bound.put(p.name(),binding.apply("${"+p.name()+"}")));
        String topic = bound.getOrDefault("topic","t"), prefix = bound.getOrDefault("prefix","");
        if (BASELINES.contains(id)) return baseline(id,params,bound,topic,prefix);
        if (PRODUCE.equals(id)) return produce(revision, params, bound, topic, prefix);
        if (TRANSACTION.equals(id)) return transaction(revision, params, bound, topic, prefix);
        if (LEADER.equals(id)) return leader(params,bound,topic,prefix);
        return offset(revision,params,bound,topic);
    }
    private static Entry entry(String id,String revision,String description,List<Fragment.Parameter> params,
            Map<String,String> args,String topic,String group,int partitions,List<Step> steps,List<Assertion> assertions,
            List<Phase> phases,List<String> instructions) {
        return entry(id,revision,description,params,args,topic,group,1,partitions,steps,assertions,phases,instructions);
    }
    private static Entry entry(String id,String revision,String description,List<Fragment.Parameter> params,
            Map<String,String> args,String topic,String group,int brokers,int partitions,List<Step> steps,List<Assertion> assertions,
            List<Phase> phases,List<String> instructions) {
        var scenario = new Scenario(id,new ClusterSpecification(brokers,List.of(new TopicSpec(topic,partitions)),KafkaTarget.of(3,7)),
                Set.of(),steps,assertions,Duration.ofMinutes(3));
        return new Entry(id,revision,description,scenario,params,args,topic,group,phases,instructions,false,Optional.empty());
    }
    private static RecordInput record(int p,String value) { return new RecordInput(p,value,value); }
    private static Phase phase(Operation operation,String checkpoint,RecordInput... records) {
        return new Phase(operation,List.of(records),checkpoint,Optional.empty(),0);
    }
    private static Phase checkedPhase(Operation operation,String checkpoint,Readback readback,RecordInput... records) {
        return new Phase(operation,List.of(records),checkpoint,Optional.of(readback),0);
    }
    private static Readback prefix(ReadIsolation isolation, RecordInput... records) {
        Map<Integer,Long> next = new HashMap<>();
        List<ExpectedRecord> expected = new ArrayList<>();
        for (var record : records) {
            long offset = next.getOrDefault(record.partition(), 0L);
            expected.add(new ExpectedRecord(record.partition(), offset, record.key(), record.value()));
            next.put(record.partition(), offset+1);
        }
        return new Readback(isolation,expected);
    }
    private static void checkpoint(List<Step> steps,String name) { steps.add(new Step.AwaitWorkloadCheckpoint(name)); }
    private static void resume(List<Step> steps,String name) { steps.add(new Step.ResumeWorkload(name)); }
    private static Step.Witness witness(String name,StateQuery query,ConsistencyGuarantee minimum,Step.WitnessTiming timing) {
        return new Step.Witness(name,new StateRequest(query,minimum),timing);
    }
    private static void offsets(List<Step> steps,String name,TopicPartition p,Step.WitnessTiming timing) {
        steps.add(witness(name,new StateQuery.PartitionOffsets(Set.of(p)),ConsistencyGuarantee.AT_LEAST_FRONTIER,timing));
    }
    private static Step.Witness log(String name,TopicPartition p,ReadIsolation isolation) {
        return witness(name,new StateQuery.LogRead(p,32,isolation),ConsistencyGuarantee.UNORDERED,Step.WitnessTiming.AFTER_WORKLOAD);
    }
    private static ExactLogOracle exact(String name,TopicPartition p,long end,long[] offsets,String... values) {
        List<StateValue.LogRecord> records = new ArrayList<>();
        for(int i=0;i<values.length;i++) { byte[] b=values[i].getBytes(StandardCharsets.UTF_8); records.add(new StateValue.LogRecord(offsets[i],b,b)); }
        return new ExactLogOracle(name,p,0,end,records);
    }
    private static ExactLogOracle exactRecords(String name,TopicPartition p,RecordInput... inputs) {
        List<StateValue.LogRecord> records = new ArrayList<>();
        for (int i=0;i<inputs.length;i++) {
            var record = inputs[i];
            records.add(new StateValue.LogRecord(i,record.key()==null?null:record.key().getBytes(StandardCharsets.UTF_8),record.value().getBytes(StandardCharsets.UTF_8)));
        }
        return new ExactLogOracle(name,p,0,inputs.length,records);
    }
    /** Portable baseline contracts formerly independently specified by proxy consumers. */
    private static Entry baseline(String id,List<Fragment.Parameter> params,Map<String,String> args,String topic,String prefix) {
        var p = new TopicPartition(topic,0);
        List<Step> steps = new ArrayList<>();
        List<Assertion> assertions = new ArrayList<>();
        List<Phase> phases = new ArrayList<>();
        String description;
        String group = args.getOrDefault("group", "");
        boolean nonIdempotent = !DURABILITY.equals(id) && !APPLIED_TIMEOUT.equals(id);
        int partitions = PARTIAL_COMMIT.equals(id) ? 2 : 1;
        int brokers = 2; // same two-broker environment as the original contracts
        if (TRIGGERED_LEADER.equals(id)) steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(p,new BrokerId(0))));
        steps.add(new Step.StartWorkload());
        phases.add(phase(Operation.READY,"ready")); checkpoint(steps,"ready");
        switch (id) {
            case DURABILITY -> {
                description = "Four acknowledged idempotent sends correspond to exactly four durable appends.";
                offsets(steps,"empty",p,Step.WitnessTiming.WHEN_REACHED); resume(steps,"ready");
                var records = new ArrayList<RecordInput>();
                for (int i=0; i<4; i++) records.add(new RecordInput(0,null,prefix+"idem-"+i));
                phases.add(new Phase(Operation.PRODUCE,records,"",Optional.empty(),0));
                steps.add(new Step.AwaitWorkload()); offsets(steps,"final",p,Step.WitnessTiming.AFTER_WORKLOAD);
                steps.add(log("records",p,ReadIsolation.READ_UNCOMMITTED));
                assertions.add(new StateInvariantOracle("acknowledgements equal durable appends",List.of(
                        new StateInvariant.EndOffset("empty",p,Comparison.EXACTLY,0),
                        new StateInvariant.EndOffset("final",p,Comparison.EXACTLY,4))));
                assertions.add(new RequestObservedAssertion(Optional.of(KafkaApiKey.of(0)),1));
                assertions.add(exactRecords("records",p,records.toArray(RecordInput[]::new)));
            }
            case ROUNDTRIP -> {
                description = "Named-topic Metadata, a non-idempotent Produce and readback of the acknowledged record.";
                resume(steps,"ready"); phases.add(phase(Operation.METADATA,""));
                var record = new RecordInput(0,"k","v-"+topic);
                phases.add(checkedPhase(Operation.PRODUCE,"",new Readback(ReadIsolation.READ_UNCOMMITTED,prefix(ReadIsolation.READ_UNCOMMITTED,record).records(),true),record));
                steps.add(new Step.AwaitWorkload()); steps.add(log("records",p,ReadIsolation.READ_UNCOMMITTED));
                assertions.add(new RequestObservedAssertion(Optional.of(KafkaApiKey.of(0)),1));
                assertions.add(exactRecords("records",p,record));
            }
            case DISCOVERY -> {
                description = "After named-topic Metadata, group coordinator discovery succeeds; only load-in-progress may be retried.";
                resume(steps,"ready"); phases.add(phase(Operation.METADATA,""));
                phases.add(phase(Operation.FIND_GROUP_COORDINATOR,"")); steps.add(new Step.AwaitWorkload());
                assertions.add(new RequestObservedAssertion(Optional.of(KafkaApiKey.of(10)),1));
            }
            case METADATA_ISOLATION -> {
                description = "Discover a topic, create a different topic, discover it, then rediscover the first topic without errors.";
                String late = args.get("late");
                if (late.equals(topic)) throw new IllegalArgumentException("early and late topics must differ");
                resume(steps,"ready"); phases.add(phase(Operation.METADATA_EXPECT_TOPIC,"early"));
                checkpoint(steps,"early"); steps.add(new Step.Mutate(new ClusterMutation.CreateTopic(new TopicSpec(late,1)))); resume(steps,"early");
                phases.add(new Phase(Operation.METADATA_EXPECT_TOPIC,List.of(),"",Optional.empty(),0,late));
                phases.add(phase(Operation.METADATA_EXPECT_TOPIC,"")); steps.add(new Step.AwaitWorkload());
                // The external Metadata responses are checked by the native adapter; the trace independently proves traffic reached Kafka.
                assertions.add(new RequestObservedAssertion(Optional.of(KafkaApiKey.of(3)),1));
            }
            case TRIGGERED_LEADER -> {
                description = "A native leader move triggered by the next Produce, followed by acknowledged recovery (no injected error).";
                resume(steps,"ready"); phases.add(phase(Operation.PRODUCE,"baseline",new RecordInput(0,null,"before")));
                checkpoint(steps,"baseline");
                steps.add(witness("leader-before",StateQuery.Topology.ofTopics(topic),ConsistencyGuarantee.AT_LEAST_FRONTIER,Step.WitnessTiming.WHEN_REACHED));
                steps.add(new Step.Inject(new FaultRule(MOVED_LEADER,RequestSelector.of(KafkaApiKey.of(0),topic,0,new Occurrence(1,OccurrenceScope.CLUSTER)),
                        RequestPhase.BEFORE_APPLY,new RuleAction.ApplyMutation(new ClusterMutation.MoveLeader(p,new BrokerId(1))))));
                resume(steps,"baseline"); phases.add(phase(Operation.PRODUCE,"triggered",new RecordInput(0,null,"triggering")));
                checkpoint(steps,"triggered");
                steps.add(witness("leader-after",StateQuery.Topology.ofTopics(topic),ConsistencyGuarantee.AT_LEAST_FRONTIER,Step.WitnessTiming.WHEN_REACHED));
                resume(steps,"triggered"); phases.add(phase(Operation.PRODUCE_RECOVER,"",new RecordInput(0,null,"after-move")));
                steps.add(new Step.AwaitWorkload());
                steps.add(witness("leader-final",StateQuery.Topology.ofTopics(topic),ConsistencyGuarantee.AT_LEAST_FRONTIER,Step.WitnessTiming.AFTER_WORKLOAD));
                assertions.add(new FaultAppliedAssertion(MOVED_LEADER,1));
                assertions.add(new TopologyRecoveryOracle(p,Optional.empty(),"leader-before","leader-after","leader-final"));
            }
            case PARTIAL_COMMIT -> {
                description = "One two-partition OffsetCommit accepts partition zero and rejects partition one; only the accepted offset is stored and visible.";
                var rejected = new TopicPartition(topic,1);
                resume(steps,"ready"); phases.add(phase(Operation.METADATA,"primed")); checkpoint(steps,"primed");
                var rule = new RuleId("partial-commit");
                steps.add(new Step.Inject(new FaultRule(new RuleId("partial-commit"),new RequestSelector(KafkaApiKey.of(8),Optional.of(topic),Optional.of(1),Optional.of(group),new Occurrence(1,OccurrenceScope.CLUSTER)),
                        RequestPhase.BEFORE_APPLY,new RuleAction.ReturnPartitionError(KafkaErrorCode.of(-1)))));
                resume(steps,"primed");
                phases.add(new Phase(Operation.COMMIT_PARTITIONS,List.of(),"committed",Optional.empty(),0,"",List.of(new OffsetCheck(0,100,0,false),new OffsetCheck(1,101,-1,false))));
                checkpoint(steps,"committed");
                steps.add(witness("committed-offsets",new StateQuery.CommittedOffsets(group,Set.of(p,rejected)),ConsistencyGuarantee.AT_LEAST_FRONTIER,Step.WitnessTiming.WHEN_REACHED));
                resume(steps,"committed");
                phases.add(new Phase(Operation.FETCH_COMMITTED_OFFSETS,List.of(),"",Optional.empty(),0,"",List.of(new OffsetCheck(0,100,0,false),new OffsetCheck(1,-1,0,true))));
                steps.add(new Step.AwaitWorkload());
                assertions.add(new FaultAppliedAssertion(rule,1));
                assertions.add(new StateInvariantOracle("only successful partition commit is stored",List.of(
                        new StateInvariant.CommittedOffset("committed-offsets",p,Comparison.EXACTLY,100),
                        new StateInvariant.CommittedAbsent("committed-offsets",rejected))));
            }
            case APPLIED_TIMEOUT -> {
                description = "An idempotent Produce receives REQUEST_TIMED_OUT after apply, retries under the same identity and leaves exactly two records.";
                var before = new RecordInput(0,null,"before"); var ambiguous = new RecordInput(0,null,"ambiguous");
                offsets(steps,"empty",p,Step.WitnessTiming.WHEN_REACHED); resume(steps,"ready");
                phases.add(phase(Operation.PRODUCE,"baseline",before)); checkpoint(steps,"baseline"); offsets(steps,"before",p,Step.WitnessTiming.WHEN_REACHED);
                steps.add(new Step.Inject(new FaultRule(LOST,RequestSelector.of(KafkaApiKey.of(0),topic,0,new Occurrence(1,OccurrenceScope.CLUSTER)),
                        RequestPhase.AFTER_APPLY_BEFORE_RESPONSE,new RuleAction.ReturnError(KafkaErrorCode.of(7)))));
                resume(steps,"baseline"); phases.add(checkedPhase(Operation.PRODUCE,"retried",prefix(ReadIsolation.READ_UNCOMMITTED,before,ambiguous),ambiguous));
                checkpoint(steps,"retried"); offsets(steps,"retry",p,Step.WitnessTiming.WHEN_REACHED);
                resume(steps,"retried"); steps.add(new Step.AwaitWorkload()); steps.add(log("records",p,ReadIsolation.READ_UNCOMMITTED));
                assertions.add(new FaultAppliedAssertion(LOST,1));
                assertions.add(new RetryIdentityOracle(LOST,p,"retry",OptionalInt.of(7)));
                assertions.add(new StateInvariantOracle("isolated partition end offsets",List.of(
                        new StateInvariant.EndOffset("empty",p,Comparison.EXACTLY,0),new StateInvariant.EndOffset("before",p,Comparison.EXACTLY,1),new StateInvariant.EndOffset("retry",p,Comparison.EXACTLY,2))));
                assertions.add(exactRecords("records",p,before,ambiguous));
            }
            default -> throw new IllegalArgumentException("unknown baseline " + id);
        }
        var scenario = new Scenario(id,new ClusterSpecification(brokers,List.of(new TopicSpec(topic,partitions)),KafkaTarget.of(3,7)),
                Set.of(),steps,assertions,Duration.ofMinutes(3));
        return new Entry(id,"1",description,scenario,params,args,topic,group,phases,List.of(description),nonIdempotent, PARTIAL_COMMIT.equals(id) ? Optional.of(KafkaTarget.of(3,8)) : Optional.empty());
    }
    private static Entry produce(String rev,List<Fragment.Parameter> params,Map<String,String> args,String topic,String prefix) {
        var p = new TopicPartition(topic,0);
        boolean complete = rev.equals("4");
        ReadIsolation isolation = complete ? ReadIsolation.READ_UNCOMMITTED : ReadIsolation.READ_COMMITTED;
        List<Step> steps = new ArrayList<>(); steps.add(new Step.StartWorkload());
        checkpoint(steps,"ready"); offsets(steps,"empty",p,Step.WitnessTiming.WHEN_REACHED); resume(steps,"ready");
        checkpoint(steps,"baseline"); offsets(steps,"before",p,Step.WitnessTiming.WHEN_REACHED);
        steps.add(new Step.Inject(new FaultRule(LOST,RequestSelector.of(KafkaApiKey.of(0),topic,0,new Occurrence(1,OccurrenceScope.CLUSTER)),
                RequestPhase.AFTER_APPLY_BEFORE_RESPONSE,new RuleAction.DisconnectConnection())));
        resume(steps,"baseline"); checkpoint(steps,"retried"); offsets(steps,"retry",p,Step.WitnessTiming.WHEN_REACHED);
        if (complete) steps.add(witness("retry-records",new StateQuery.LogRead(p,32,isolation),ConsistencyGuarantee.UNORDERED,Step.WitnessTiming.WHEN_REACHED));
        resume(steps,"retried");
        steps.add(new Step.AwaitWorkload()); offsets(steps,"final",p,Step.WitnessTiming.AFTER_WORKLOAD);
        List<StateInvariant> invariants = new ArrayList<>(); String[] names={"empty","before","retry","final"};
        for(int i=0;i<names.length;i++) invariants.add(new StateInvariant.EndOffset(names[i],p,Comparison.EXACTLY,i));
        List<Assertion> assertions = new ArrayList<>(List.of(new FaultAppliedAssertion(LOST,1),new RetryIdentityOracle(LOST,p,"retry"),
                new StateInvariantOracle("isolated partition end offsets",invariants)));
        String before=prefix+"before", ambiguous=prefix+"ambiguous", after=prefix+"after";
        RecordInput first = complete ? new RecordInput(0,null,before) : record(0,before);
        RecordInput second = complete ? new RecordInput(0,null,ambiguous) : record(0,ambiguous);
        RecordInput third = complete ? new RecordInput(0,null,after) : record(0,after);
        if(!rev.equals("1")) { steps.add(log("records",p,isolation)); assertions.add(exactRecords("records",p,first,second,third)); }
        if(complete) assertions.add(exactRecords("retry-records",p,first,second));
        String description = switch (rev) {
            case "1" -> "Idempotent Produce retry preserves batch identity, acknowledgement mode and partition end offsets after an applied disconnect.";
            case "2" -> "The revision 1 retry scenario with independent exact record-level durability and uniqueness evidence.";
            case "3" -> "Parameterized idempotent Produce retry after applied disconnect with exact record evidence.";
            default -> "Two-broker idempotent Produce recovery with exact null-key records before continuation and at completion, in the read-uncommitted view.";
        };
        List<String> instructions = new ArrayList<>(List.of(
                "Use one idempotent producer, acks=all, explicit partition t/0, one record per Produce. No other producers to t.",
                "ready: start and verify the SUT before signalling arrival; no Produce yet.",
                "baseline: send before, wait for acknowledgement, then arrive; wait for resume before sending ambiguous.",
                "retried: send ambiguous and wait for acknowledgement, read back before and ambiguous, then arrive; wait for resume."));
        if (rev.equals("1")) instructions.add("Send after using the same producer; read back all three values in order; complete only after these checks. Record readback is consumer evidence, not a backend log witness.");
        else instructions.add("Send after using the same producer, confirm acknowledgements and read back all three records; KESTREL independently checks exact committed log contents.");
        if (rev.equals("3")) instructions = List.of("Use one idempotent producer, acks=all, uncompressed, one record per request on the declared partition. Isolate the topic.",
                "Execute the declared phases in order; wait for resume after each checkpoint. Complete only after acknowledged sends and required client readback.");
        if (complete) instructions = List.of("Use one idempotent producer, acks=all, uncompressed, explicit partition, no other writer. Send the declared null-key records.",
                "Check read-uncommitted records through the SUT before the retried checkpoint and at completion. KESTREL independently reads the exact records at both boundaries.");
        return entry(PRODUCE,rev,description,params,args,topic,"",complete?2:1,1,steps,assertions,
                List.of(phase(Operation.READY,"ready"),phase(Operation.PRODUCE,"baseline",first),
                        checkedPhase(Operation.PRODUCE,"retried",prefix(isolation,first,second),second),
                        checkedPhase(Operation.PRODUCE,"",prefix(isolation,first,second,third),third)),
                instructions);
    }
    private static Entry transaction(String rev,List<Fragment.Parameter> params,Map<String,String> args,String topic,String prefix) {
        List<Step> steps=new ArrayList<>(); steps.add(new Step.StartWorkload()); checkpoint(steps,"ready");
        offsets(steps,"empty",new TopicPartition(topic,0),Step.WitnessTiming.WHEN_REACHED); resume(steps,"ready"); steps.add(new Step.AwaitWorkload());
        List<Assertion> assertions=new ArrayList<>(); String committed=prefix+"committed", aborted=prefix+"aborted";
        for(int i=0;i<2;i++) { var p=new TopicPartition(topic,i); String c="committed-"+i,u="uncommitted-"+i;
            steps.add(log(c,p,ReadIsolation.READ_COMMITTED)); steps.add(log(u,p,ReadIsolation.READ_UNCOMMITTED));
            assertions.add(exact(c,p,4,new long[]{0},committed)); assertions.add(exact(u,p,4,new long[]{0,2},committed,aborted)); }
        return entry(TRANSACTION,rev,"Committed records on both partitions are visible; aborted records are present physically but absent from read_committed.",params,args,topic,"",2,steps,assertions,
                List.of(phase(Operation.READY,"ready"),phase(Operation.COMMIT_TRANSACTION,"",record(0,committed),record(1,committed)),
                        checkedPhase(Operation.ABORT_TRANSACTION,"",prefix(ReadIsolation.READ_COMMITTED,record(0,committed),record(1,committed)),record(0,aborted),record(1,aborted))),
                rev.equals("1") ? List.of("ready: establish SUT readiness; no producer writes yet.",
                        "Use one transactional producer; commit one record keyed/valued committed on each of t/0 and t/1; abort one record keyed/valued aborted on each partition. Wait for transaction completion before signalling final completion.") :
                        List.of("Use a single transactional producer with uncompressed batches. Commit then abort; read committed through the SUT. Empty checkpoint on an intermediate phase means continue, not complete."));
    }
    /** Two live brokers; the mutation and retriable error happen at an explicit quiescent boundary.
     * No claim of an in-flight leader roll or a naturally occurring stale-leader error. */
    private static Entry leader(List<Fragment.Parameter> params,Map<String,String> args,String topic,String prefix) {
        var p=new TopicPartition(topic,0);
        var topology=StateQuery.Topology.ofTopics(topic);
        List<Step> steps=new ArrayList<>();
        // Fix the initial route before the SUT sees any endpoint. A leader assignment to its current broker is allowed.
        steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(p,new BrokerId(0))));
        steps.add(new Step.StartWorkload()); checkpoint(steps,"ready");
        offsets(steps,"empty",p,Step.WitnessTiming.WHEN_REACHED); resume(steps,"ready");
        checkpoint(steps,"baseline"); offsets(steps,"before",p,Step.WitnessTiming.WHEN_REACHED);
        steps.add(witness("leader-before",topology,ConsistencyGuarantee.AT_LEAST_FRONTIER,Step.WitnessTiming.WHEN_REACHED));
        steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(p,new BrokerId(1))));
        steps.add(witness("leader-after",topology,ConsistencyGuarantee.AT_LEAST_FRONTIER,Step.WitnessTiming.WHEN_REACHED));
        steps.add(new Step.Inject(new FaultRule(MOVED_LEADER,RequestSelector.of(KafkaApiKey.of(0),topic,0,new Occurrence(1,OccurrenceScope.CLUSTER)),
                RequestPhase.BEFORE_APPLY,new RuleAction.ReturnError(KafkaErrorCode.of(6)))));
        resume(steps,"baseline"); checkpoint(steps,"recovered");
        offsets(steps,"retry",p,Step.WitnessTiming.WHEN_REACHED); resume(steps,"recovered");
        steps.add(new Step.AwaitWorkload()); offsets(steps,"final",p,Step.WitnessTiming.AFTER_WORKLOAD);
        steps.add(witness("leader-final",topology,ConsistencyGuarantee.AT_LEAST_FRONTIER,Step.WitnessTiming.AFTER_WORKLOAD));
        steps.add(log("records",p,ReadIsolation.READ_COMMITTED));
        String before=prefix+"before", moved=prefix+"moved", after=prefix+"after";
        List<Assertion> assertions=List.of(new FaultAppliedAssertion(MOVED_LEADER,1),
                new TopologyRecoveryOracle(p,Optional.empty(),"leader-before","leader-after","leader-final"),
                new StateInvariantOracle("leader move preserves isolated partition end offsets",List.of(
                        new StateInvariant.EndOffset("empty",p,Comparison.EXACTLY,0),
                        new StateInvariant.EndOffset("before",p,Comparison.EXACTLY,1),
                        new StateInvariant.EndOffset("retry",p,Comparison.EXACTLY,2),
                        new StateInvariant.EndOffset("final",p,Comparison.EXACTLY,3))),
                exact("records",p,3,new long[]{0,1,2},before,moved,after));
        return entry(LEADER,"1","Quiescent leader movement followed by a one-shot NOT_LEADER_OR_FOLLOWER Produce error; same producer recovers and preserves exact log contents.",
                params,args,topic,"",2,1,steps,assertions,
                List.of(phase(Operation.READY,"ready"),phase(Operation.PRODUCE,"baseline",record(0,before)),
                        checkedPhase(Operation.PRODUCE,"recovered",prefix(ReadIsolation.READ_COMMITTED,record(0,before),record(0,moved)),record(0,moved)),
                        checkedPhase(Operation.PRODUCE,"",prefix(ReadIsolation.READ_COMMITTED,record(0,before),record(0,moved),record(0,after)),record(0,after))),
                List.of("Use one idempotent producer, acks=all, uncompressed, explicit partition, no other writer. Reuse the producer across both broker assignments.",
                        "Leader 0 is established before startup. After baseline KESTREL changes it to 1 and arms one synthetic retriable error. Do not issue extra Produce while at a checkpoint.",
                        "The engine checks fault application, changed leader, clean selected Produce on both witnessed leaders and exact records. No in-flight or automatic metadata-refresh timing guarantee."));
    }
    private static Entry offset(String revision,List<Fragment.Parameter> params,Map<String,String> args,String topic) {
        String group=args.get("group"); int offset=Integer.parseInt(args.get("offset")); var p=new TopicPartition(topic,0);
        List<Step> steps=new ArrayList<>(); steps.add(new Step.StartWorkload()); checkpoint(steps,"ready"); resume(steps,"ready");
        checkpoint(steps,"baseline");
        var query=new StateQuery.CommittedOffsets(group,Set.of(p));
        steps.add(witness("baseline-commit",query,ConsistencyGuarantee.UNORDERED,Step.WitnessTiming.WHEN_REACHED));
        steps.add(new Step.Inject(new FaultRule(COMMIT,RequestSelector.ofGroup(KafkaApiKey.of(8),group,new Occurrence(1,OccurrenceScope.CLUSTER)),
                RequestPhase.AFTER_APPLY_BEFORE_RESPONSE,new RuleAction.ReturnError(KafkaErrorCode.of(7)))));
        resume(steps,"baseline"); checkpoint(steps,"ambiguous");
        steps.add(witness("ambiguous-commit",query,ConsistencyGuarantee.AT_LEAST_FRONTIER,Step.WitnessTiming.WHEN_REACHED));
        boolean move=revision.equals("2");
        var topology=new StateQuery.Topology(Set.of(),Set.of(group));
        if(move) {
            steps.add(witness("coordinator-before",topology,ConsistencyGuarantee.AT_LEAST_FRONTIER,Step.WitnessTiming.WHEN_REACHED));
            steps.add(new Step.Mutate(ClusterMutation.MoveGroupCoordinator.of(group)));
            steps.add(witness("coordinator-after",topology,ConsistencyGuarantee.AT_LEAST_FRONTIER,Step.WitnessTiming.WHEN_REACHED));
            steps.add(witness("moved-commit",query,ConsistencyGuarantee.AT_LEAST_FRONTIER,Step.WitnessTiming.WHEN_REACHED));
        }
        resume(steps,"ambiguous");
        steps.add(new Step.AwaitWorkload()); steps.add(witness("final-commit",query,ConsistencyGuarantee.AT_LEAST_FRONTIER,Step.WitnessTiming.AFTER_WORKLOAD));
        List<StateInvariant> commits=new ArrayList<>(List.of(
                new StateInvariant.CommittedOffset("baseline-commit",p,Comparison.EXACTLY,0),
                new StateInvariant.CommittedOffset("ambiguous-commit",p,Comparison.EXACTLY,offset),
                new StateInvariant.CommittedOffset("final-commit",p,Comparison.EXACTLY,offset)));
        if(move) {
            commits.add(new StateInvariant.CommittedOffset("moved-commit",p,Comparison.EXACTLY,offset));
            steps.add(witness("coordinator-final",topology,ConsistencyGuarantee.AT_LEAST_FRONTIER,Step.WitnessTiming.AFTER_WORKLOAD));
        }
        List<Assertion> assertions=new ArrayList<>(List.of(new FaultAppliedAssertion(COMMIT,1),new OffsetCommitRetryOracle(COMMIT,group,p,"ambiguous-commit","final-commit"),
                new StateInvariantOracle("ambiguous commit is applied and retry preserves it",commits)));
        // Seed real records; committed next offset is not beyond the end. One record at each offset.
        List<RecordInput> records=new ArrayList<>(); List<StateValue.LogRecord> expected=new ArrayList<>();
        for(int i=0;i<offset;i++){ String v="record-"+i; records.add(record(0,v)); byte[] b=v.getBytes(StandardCharsets.UTF_8); expected.add(new StateValue.LogRecord(i,b,b)); }
        steps.add(log("records",p,ReadIsolation.READ_COMMITTED));
        assertions.add(new ExactLogOracle("records",p,0,offset,expected));
        if(move) assertions.add(new TopologyRecoveryOracle(p,Optional.of(group),"coordinator-before","coordinator-after","coordinator-final"));
        return entry(OFFSET,revision,move ? "After-apply OffsetCommit timeout, coordinator move and explicit rediscovery before retry" : "After-apply OffsetCommit timeout; same group retries the same next offset",params,args,topic,group,move?2:1,1,steps,assertions,
                List.of(phase(Operation.READY,"ready"),new Phase(Operation.PRODUCE,records,"",Optional.empty(),0),
                        new Phase(Operation.COMMIT_OFFSET,List.of(),"baseline",Optional.empty(),0),
                        new Phase(Operation.COMMIT_OFFSET_EXPECT_TIMEOUT,List.of(),"ambiguous",Optional.empty(),offset),
                        new Phase(Operation.COMMIT_OFFSET_RETRY,List.of(),"",Optional.of(prefix(ReadIsolation.READ_COMMITTED,records.toArray(RecordInput[]::new))),offset)),
                move ? List.of("Use a simple group commit outside group membership; no other commits. Require REQUEST_TIMED_OUT before signalling ambiguous.",
                        "KESTREL moves the coordinator while paused and checks the committed offset before allowing retry. Explicitly rediscover the coordinator after resume; retry identical next offset and require success and offset readback.",
                        "This is explicit rediscovery, not automatic recovery of an active consumer group. The engine checks the changed coordinator and clean commits on both witnessed routes.") :
                        List.of("Use a simple group commit outside group membership; no other commits. Require the first faulted response to report REQUEST_TIMED_OUT before signalling ambiguous. Retry identical next offset and require success."));
    }
}
