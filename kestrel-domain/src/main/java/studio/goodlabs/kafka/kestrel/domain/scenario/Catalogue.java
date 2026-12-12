// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import studio.goodlabs.kafka.kestrel.domain.identity.WitnessRef;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.cluster.*;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;

/**
 * Built-in, immutable recipes. Java and remote consumers use the same scenario and workload contract.
 *
 * <p><b>Discovery.</b> A recipe is identified by an exact {@link Reference} (id and revision); there is no latest or
 * nearest revision. {@link #descriptors()} and {@link #describe} give unbound metadata, {@link #list()} gives every
 * revision bound with its defaults, and {@link #instantiate} binds chosen arguments into an {@link Entry}. All of them derive
 * from one registration source, and none provisions anything.
 *
 * <p><b>What an entry is not.</b> A descriptor or entry declares a recipe, its parameters and the shape of its workload. It
 * does not say that any backend, client or Kafka version supports it: support is negotiated when it runs, and an entry
 * that cannot run ends as {@code Unsupported}, {@code Inapplicable} or {@code Invalid}, never as a pass. The workload form
 * says what the consumer must supply; it is not an implementation.
 *
 * <p><b>Errors.</b> {@link #describe} reports an unknown reference as {@link NoSuchElementException}. {@link #instantiate} and
 * {@link #verify} report an unknown id or revision, and a missing, unknown or invalid argument, as
 * {@link IllegalArgumentException}.
 */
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

    /**
     * Unbound catalogue metadata: the recipe's description, its parameters and the form of workload it declares. Required
     * parameters need not have defaults, so a descriptor is not necessarily instantiable without arguments.
     */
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
    /**
     * A recipe bound to its arguments: the portable definition together with the canonical bound arguments (defaults
     * included) and the workload description the consumer drives. Starting a run from an entry records the catalogue
     * revision and arguments in the run's provenance, and {@link #verify} refuses an entry that was hand-built or altered
     * but carries a catalogue label. The definition carries no target and declares an external workload.
     */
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
            this(id, revision, description, new PortableScenario(statingJudged(scenario, actorWorkload), contract(actorWorkload)), parameters,
                    arguments, topic, group, phases, instructions, nonIdempotentProducer, maxClientTarget);
        }
        /**
         * Recipe construction states, explicitly and after the recipe's own assertions, the data-read and exact-wire obligations the plan
         * declares, because {@link PortableScenario} refuses a definition that omits them (#455). It never adds one an author wrote.
         */
        static WorkloadContract contract(Optional<ActorWorkload> plan) {
            return plan.<WorkloadContract>map(WorkloadContract.ActorPlan::new).orElseGet(WorkloadContract.Untyped::new);
        }
        private static Scenario statingJudged(Scenario scenario, Optional<ActorWorkload> plan) {
            if (plan.isEmpty()) return scenario;
            var assertions = new ArrayList<>(scenario.assertions());
            if (assertions.stream().noneMatch(ActorReadOracle.class::isInstance)) ActorReadAdmission.oracle(plan.get()).ifPresent(assertions::add);
            if (assertions.stream().noneMatch(ActorWireOracle.class::isInstance)) ActorWireAdmission.oracle(plan.get()).ifPresent(assertions::add);
            if (assertions.size() == scenario.assertions().size()) return scenario;
            return new Scenario(scenario.name(), scenario.cluster(), scenario.requirements(), scenario.steps(), assertions, scenario.deadline(),
                    scenario.compatibility(), scenario.variants(), scenario.premises(), scenario.resolvedFrom());
        }
        public Entry {
            parameters = List.copyOf(parameters); arguments = Map.copyOf(arguments);
            phases = List.copyOf(phases); instructions = List.copyOf(instructions);
            Objects.requireNonNull(maxClientTarget); Objects.requireNonNull(definition);
            if (!definition.hasWorkload()) throw new IllegalArgumentException("catalogue requires an external workload");
            if (definition.actorPlan().isPresent() && (!phases.isEmpty() || !definition.actorPlan().orElseThrow().topic().equals(topic)))
                throw new IllegalArgumentException("actor workload must match the recipe topic and replace linear phases");
            // A legacy phase readback is a verdict-bearing obligation too (#455): the entry must state exactly the assertion that judges it.
            var judgedReadbacks = definition.scenario().assertions().stream().filter(ReadbackOracle.class::isInstance).toList();
            if (!judgedReadbacks.equals(readbackOracle(phases).stream().toList()))
                throw new IllegalArgumentException("the phase readbacks and the readback assertions of the entry differ");
            if (nonIdempotentProducer && phases.stream().anyMatch(p -> p.operation() == Operation.COMMIT_TRANSACTION || p.operation() == Operation.ABORT_TRANSACTION))
                throw new IllegalArgumentException("transactional producer must be idempotent");
        }
        public Scenario scenario() { return definition.scenario(); }
        public Optional<ActorWorkload> actorWorkload() { return definition.actorPlan(); }
        public boolean transactionalProducer() {
            return phases.stream().anyMatch(p -> p.operation() == Operation.COMMIT_TRANSACTION || p.operation() == Operation.ABORT_TRANSACTION);
        }
    }
    /**
     * Typed plans that declare a data read (Readback, ReadTopics, ReadValuesWindow, NoCommittedRecords) are registered only as the
     * revision that judges the client's report of it (#455): the revision after the recipe's own. The recipe is unchanged; the
     * earlier revision, whose Passed did not establish the read, is retired and no longer registered. A test holds this set equal to
     * the typed entries that declare such a read.
     */
    private static final Set<String> ACTOR_READ_IDS = Set.of(
            "fetch.fenced-epoch-relay", "fetch.future-epoch-relay", "metadata.absent-leader-recovery",
            "produce.acknowledgment-modes", "produce.after-append-replica-shortfall", "produce.before-apply-disconnect-idempotent",
            "produce.before-apply-disconnect-plain", "produce.compressed-leader-roll-gzip", "produce.compressed-leader-roll-lz4",
            "produce.compressed-leader-roll-snappy", "produce.compressed-leader-roll-zstd", "produce.existing-client-leader-move",
            "produce.held-head-pipeline", "produce.leader-recovery-intervention", "produce.oversized-terminal",
            "produce.sequence-error-route-stability", "produce.stale-leader-answer", "transaction.abortable-end-recovery",
            "transaction.abortable-produce-recovery", "transaction.acknowledged-abort-finality", "transaction.broker-timeout-recovery",
            "transaction.classic-coordinator-move", "transaction.classic-offset-atomicity", "transaction.classic-protocol-order",
            "transaction.competing-producer-fencing", "transaction.concurrent-transactions-retry", "transaction.coordinator-restart-abort",
            "transaction.end-abort-response-loss", "transaction.end-commit-response-loss", "transaction.enrol-response-loss",
            "transaction.implicit-offset-atomicity", "transaction.implicit-protocol-order", "transaction.init-response-loss",
            "transaction.invalid-epoch-end", "transaction.invalid-epoch-enrol", "transaction.invalid-state-end",
            "transaction.invalid-state-enrol", "transaction.multi-partition-leader-move", "transaction.native-produce-identity",
            "transaction.overlapping-init-fencing", "transaction.producer-fenced-end", "transaction.producer-fenced-enrol",
            "transaction.rejected-end-reuse", "transaction.wire-commit-abort-continuity", "transaction.wire-competing-sockets",
            "transaction.wire-fenced-end-relay", "transaction.wire-repeated-abort", "transaction.wire-unknown-producer-reinit",
            "transaction.wire-wrong-epoch-recovery");
    /**
     * Typed plans that declare an exact-wire request (WireProduce, WireListOffset, WirePartitionRead below Fetch v13, GroupExchange,
     * TransactionExchange, EstablishRouting) are registered only as the revision that judges the response the client reports it
     * received (#455): one revision after the one that judged the reads (or after the recipe's own where the entry declares no data
     * read). The recipe is unchanged; the earlier revision, whose Passed did not establish the response, is retired. A test holds this
     * set equal to the typed entries that declare such a request.
     */
    private static final Set<String> ACTOR_WIRE_IDS = Set.of(
            "consumer.applied-commit-timeout-retained", "consumer.classic-wire-lifecycle", "consumer.coordinator-loading-retained",
            "consumer.coordinator-move-commit", "consumer.coordinator-move-fetch", "consumer.coordinator-move-join",
            "consumer.coordinator-move-leave", "consumer.coordinator-move-sync", "consumer.coordinator-unavailable-rediscovery",
            "consumer.departed-offset-commit", "consumer.group-authorization-retained", "consumer.group-capacity-retained",
            "consumer.late-join-after-removal", "consumer.mixed-coordinator-discovery", "consumer.mixed-offset-fetch",
            "consumer.retired-generation-late-heartbeat", "consumer.transactional-offset-stability", "fetch.fenced-epoch-relay",
            "fetch.future-epoch-relay", "fetch.live-fenced-epoch", "fetch.retention-mid-read", "fetch.retention-reset-policy",
            "produce.after-append-replica-shortfall", "produce.duplicate-sequence-relay", "produce.non-transactional-init",
            "produce.replica-shortfall-before-apply", "transaction.overlapping-init-fencing", "transaction.wire-commit-abort-continuity",
            "transaction.wire-competing-sockets", "transaction.wire-fenced-end-relay", "transaction.wire-repeated-abort",
            "transaction.wire-unknown-producer-reinit", "transaction.wire-wrong-epoch-recovery");
    static final String READ_INSTRUCTION = "Reads are judged: for each read action of the plan, report the records you actually read through the SUT (topic, partition, offset, key, value) "
            + "under the declared isolation. A window is read for its whole declared duration. Completing without that report, or with differing records, is never a pass.";
    static final String WIRE_INSTRUCTION = "Exact-wire responses are judged: for each exact-wire request of the plan (Produce, ListOffsets, partition read, group, transaction or routing request), "
            + "report the Kafka error code(s) of the response you actually received and, where the response answers an offset, that offset. "
            + "Completing without that report, or with a differing response, is never a pass.";
    private static int enforcements(String id) {
        return (ACTOR_READ_IDS.contains(id) ? 1 : 0) + (ACTOR_WIRE_IDS.contains(id) ? 1 : 0);
    }
    private static String enforcedRevision(String id, String recipeRevision) {
        return Integer.toString(Integer.parseInt(recipeRevision) + enforcements(id));
    }
    /** The single registration source: every exact (id, revision) the catalogue holds, in catalogue order. Discovery,
     * lookup and instantiation all derive from it; there is no second index. */
    private static final List<Reference> REFERENCES = registered();
    private static final Set<Reference> REGISTERED = Set.copyOf(REFERENCES);

    private static void add(List<Reference> refs, String id, String revision) { refs.add(new Reference(id, enforcedRevision(id, revision))); }

    private static List<Reference> registered() {
        var refs = new ArrayList<Reference>();
        // Revisions that declare a client readback are registered only as the revisions that enforce it (#455); the
        // earlier revisions, whose Passed did not establish the readback, are retired and are no longer registered.
        add(refs, PRODUCE, "5");
        add(refs, PRODUCE, "6");
        add(refs, TRANSACTION, "3");
        add(refs, PRODUCE, "7");
        add(refs, TRANSACTION, "4");
        add(refs, OFFSET, "1");
        add(refs, LEADER, "2");
        add(refs, OFFSET, "2");
        add(refs, PRODUCE, "8");
        add(refs, DURABILITY, "1");
        add(refs, ROUNDTRIP, "2");
        add(refs, DISCOVERY, "1");
        add(refs, METADATA_ISOLATION, "1");
        add(refs, TRIGGERED_LEADER, "1");
        add(refs, PARTIAL_COMMIT, "1");
        add(refs, APPLIED_TIMEOUT, "2");
        add(refs, ActorCatalogue.COOPERATIVE, "1");
        add(refs, ActorCatalogue.LEAVE, "1");
        add(refs, ActorCatalogue.PIPELINE, "1");
        add(refs, ActorCatalogue.ABORT_FINALITY, "1");
        add(refs, ActorCatalogue.LOST_COMMIT, "1");
        add(refs, ActorCatalogue.LOST_ABORT, "1");
        add(refs, ActorCatalogue.CONCURRENT, "1");
        add(refs, ActorCatalogue.LOST_ENROL, "1");
        add(refs, ActorCatalogue.LOST_INIT, "1");
        add(refs, ActorCatalogue.UNAPPLIED_IDEMPOTENT, "1");
        add(refs, ActorCatalogue.UNAPPLIED_PLAIN, "1");
        add(refs, ActorCatalogue.SHORTFALL, "1");
        add(refs, ActorCatalogue.DUPLICATE, "1");
        OutcomeCatalogue.IDS.forEach(id -> add(refs, id, "1"));
        GroupWireCatalogue.IDS.forEach(id -> add(refs, id, "1"));
        RawTransactionCatalogue.IDS.forEach(id -> add(refs, id, "1"));
        TransactionProtocolCatalogue.IDS.forEach(id -> add(refs, id, "1"));
        PartitionRecoveryCatalogue.IDS.forEach(id -> add(refs, id, "1"));
        InterventionCatalogue.IDS.forEach(id -> add(refs, id, "1"));
        GroupContinuationCatalogue.IDS.forEach(id -> add(refs, id, "1"));
        LogLifecycleCatalogue.IDS.forEach(id -> add(refs, id, "1"));
        FetchLifetimeCatalogue.IDS.forEach(id -> add(refs, id, "1"));
        add(refs, NativeIdentityCatalogue.ID, "1");
        add(refs, TransactionalOffsetCatalogue.ID, "1");
        add(refs, TransactionExpiryCatalogue.ID, "1");
        AbortableTransactionCatalogue.IDS.forEach(id -> add(refs, id, "1"));
        add(refs, TransactionCoordinatorCatalogue.ID, "1");
        add(refs, CoordinatorDiscoveryCatalogue.ID, "1");
        add(refs, MixedCoordinatorCatalogue.ID, "1");
        add(refs, BatchOffsetCatalogue.ID, "1");
        add(refs, CoordinatorDirectoryCatalogue.ID, "1");
        FetchLeaderCatalogue.IDS.forEach(id -> add(refs, id, "1"));
        FetchSessionCatalogue.IDS.forEach(id -> add(refs, id, "1"));
        ProducerRoutingContinuationCatalogue.IDS.forEach(id -> add(refs, id, "1"));
        // consumer.live-unknown-member is registered at revision 2 only: revision 1 is retired, so a request for it is an unknown revision.
        LiveGroupCatalogue.IDS.forEach(id -> add(refs, id, id.equals(LiveGroupCatalogue.MEMBER) ? LiveGroupCatalogue.MEMBER_REVISION : "1"));
        MetadataContinuationCatalogue.IDS.forEach(id -> add(refs, id, "1"));
        RecoveryContinuationCatalogue.IDS.forEach(id -> add(refs, id, "1"));
        NativeProducerCatalogue.IDS.forEach(id -> add(refs, id, "1"));
        NativeConsumerCatalogue.IDS.forEach(id -> add(refs, id, "1"));
        AdminCatalogue.IDS.forEach(id -> add(refs, id, "1"));
        add(refs, LeaderEpochCatalogue.ID, "1");
        add(refs, MultiTopicCatalogue.DELETE, "1");
        add(refs, ControllerCatalogue.ID, "1");
        add(refs, GroupCapacityCatalogue.ID, "1");
        add(refs, ScopedAuthorizationCatalogue.ID, "1");
        add(refs, TaggedProtocolCatalogue.ID, "1");
        add(refs, ShareCoordinatorCatalogue.ID, "1");
        add(refs, OverlappingInitCatalogue.ID, "1");
        add(refs, DepartedCommitCatalogue.ID, "1");
        add(refs, TopicIncarnationCatalogue.ID, "1");
        OutstandingRequestCatalogue.IDS.forEach(id -> add(refs, id, "1"));
        ExternalNativeCatalogue.IDS.forEach(id -> add(refs, id, "1"));
        MetadataPipelineCatalogue.IDS.forEach(id -> add(refs, id, "1"));
        AtomicRecoveryCatalogue.IDS.forEach(id -> add(refs, id, "1"));
        BrokerLifecycleCatalogue.IDS.forEach(id -> add(refs, id, "1"));
        // produce.acknowledgment-modes is registered at revision 2 only: revision 1 is retired, so a request for it is an unknown revision.
        OutageCatalogue.IDS.forEach(id -> add(refs, id, id.equals(OutageCatalogue.ACKS) ? OutageCatalogue.ACKS_REVISION : "1"));
        ClientRecoveryCatalogue.IDS.forEach(id -> add(refs, id, "1"));
        GroupIsolationCatalogue.IDS.forEach(id -> add(refs, id, "1"));
        FetchContinuityCatalogue.IDS.forEach(id -> add(refs, id, "1"));
        TopicLifecycleCatalogue.IDS.forEach(id -> add(refs, id, "1"));
        AdminExchangeCatalogue.IDS.forEach(id -> add(refs, id, "1"));
        WireIdentityCatalogue.IDS.forEach(id -> add(refs, id, "1"));
        DirectConsumerCatalogue.IDS.forEach(id -> add(refs, id, "1"));
        add(refs, PartitionGrowthCatalogue.ID, "1");
        refs.addAll(RecipeCatalogue.REFERENCES);
        return List.copyOf(refs);
    }

    private static final class Descriptors {
        private static final List<Descriptor> ALL = REFERENCES.stream().map(Descriptors::of)
                .sorted(Comparator.comparing((Descriptor d) -> d.reference().id()).thenComparing(d -> d.reference().revision())).toList();
        private static Descriptor of(Reference reference) {
            // Registered metadata is the declaration of the registered recipe; no default is bound into the descriptor.
            var entry = instantiate(reference.id(), reference.revision(), Map.of());
            var form = entry.actorWorkload().isPresent() ? WorkloadForm.ACTOR_PLAN
                    : entry.phases().isEmpty() ? WorkloadForm.EXTERNAL : WorkloadForm.LEGACY_PHASES;
            return new Descriptor(reference, entry.description(), entry.parameters(), form);
        }
    }


    /**
     * The typed actor-plan successor of a legacy phase recipe revision (#525, S7c): the revision of the same recipe that carries every obligation of
     * the phases it replaces. Empty for every revision that is not a legacy phase recipe. A request never resolves to it by itself: the caller names it.
     */
    public static Optional<Reference> successorOf(Reference legacy) {
        Objects.requireNonNull(legacy, "legacy");
        if (!REGISTERED.contains(legacy)) return Optional.empty();
        var successor = SUCCESSORS.get(legacy);
        return Optional.ofNullable(successor);
    }
    private static final Map<Reference,Reference> SUCCESSORS = successors();
    private static Map<Reference,Reference> successors() {
        var all = new HashMap<Reference,Reference>();
        for (var revision : List.of("5","6","7","8")) all.put(new Reference(PRODUCE, revision), new Reference(PRODUCE, "9"));
        for (var revision : List.of("3","4")) all.put(new Reference(TRANSACTION, revision), new Reference(TRANSACTION, "5"));
        all.put(new Reference(OFFSET, "1"), new Reference(OFFSET, "3"));
        all.put(new Reference(OFFSET, "2"), new Reference(OFFSET, "4"));
        all.put(new Reference(LEADER, "2"), new Reference(LEADER, "3"));
        all.put(new Reference(DURABILITY, "1"), new Reference(DURABILITY, "2"));
        all.put(new Reference(ROUNDTRIP, "2"), new Reference(ROUNDTRIP, "3"));
        all.put(new Reference(DISCOVERY, "1"), new Reference(DISCOVERY, "2"));
        all.put(new Reference(METADATA_ISOLATION, "1"), new Reference(METADATA_ISOLATION, "2"));
        all.put(new Reference(TRIGGERED_LEADER, "1"), new Reference(TRIGGERED_LEADER, "2"));
        all.put(new Reference(PARTIAL_COMMIT, "1"), new Reference(PARTIAL_COMMIT, "2"));
        all.put(new Reference(APPLIED_TIMEOUT, "2"), new Reference(APPLIED_TIMEOUT, "3"));
        return Map.copyOf(all);
    }

    /** Unbound metadata of every registered exact revision, sorted by id then revision. Binds and allocates nothing. */
    public static List<Descriptor> descriptors() { return Descriptors.ALL; }

    /** Exact lookup. An unknown reference is not found; it never resolves to a latest or nearest revision. */
    public static Descriptor describe(Reference reference) {
        Objects.requireNonNull(reference, "reference");
        if (!REGISTERED.contains(reference)) throw new NoSuchElementException("unknown catalogue id or revision");
        return Descriptors.ALL.stream().filter(d -> d.reference().equals(reference)).findFirst().orElseThrow();
    }

    /**
     * Check, before an entry's identity is recorded, that it is what the catalogue registers for its exact revision and
     * canonical bound arguments. The registered recipe is re-instantiated with the entry's arguments and the entry must be equal to it in
     * every part: the whole definition by value (topology, every step and assertion with its parameters, the workload plan), the
     * declaration, the parameters and the workload description. A hand-built or
     * altered entry that merely carries a catalogue label is refused, so provenance never claims a catalogue origin the
     * definition does not have. A refusal is {@link IllegalArgumentException}.
     */
    public static void verify(Entry entry) {
        Objects.requireNonNull(entry, "entry");
        if (!contains(entry.id(), entry.revision())) throw new IllegalArgumentException("entry is not a registered catalogue revision");
        final Entry fresh;
        try { fresh = instantiate(entry.id(), entry.revision(), entry.arguments()); }
        catch (IllegalArgumentException invalid) { throw new IllegalArgumentException("entry arguments do not bind: " + invalid.getMessage()); }
        boolean same = fresh.arguments().equals(entry.arguments()) && fresh.description().equals(entry.description())
                && fresh.topic().equals(entry.topic()) && fresh.group().equals(entry.group())
                && fresh.instructions().equals(entry.instructions()) && fresh.phases().equals(entry.phases())
                && fresh.nonIdempotentProducer() == entry.nonIdempotentProducer() && fresh.maxClientTarget().equals(entry.maxClientTarget())
                && sameParameters(fresh.parameters(), entry.parameters())
                && fresh.definition().equals(entry.definition());
        if (!same) throw new IllegalArgumentException("entry does not match catalogue revision " + entry.id() + "@" + entry.revision());
    }

    private static boolean sameParameters(List<Fragment.Parameter> a, List<Fragment.Parameter> b) {
        if (a.size() != b.size()) return false;
        for (int i = 0; i < a.size(); i++) {
            var x = a.get(i); var y = b.get(i);
            if (!x.name().equals(y.name()) || x.type() != y.type() || !x.min().equals(y.min()) || !x.max().equals(y.max())
                    || !x.defaultValue().equals(y.defaultValue())
                    || !x.pattern().map(java.util.regex.Pattern::pattern).equals(y.pattern().map(java.util.regex.Pattern::pattern))) return false;
        }
        return true;
    }

    /** Defaults are complete executable instances, not unbound templates. */
    public static List<Entry> list() {
        return REFERENCES.stream().map(r -> instantiate(r.id(), r.revision(), Map.of())).toList();
    }
    /** Whether the exact id and revision is registered. Never throws; null or blank is simply not registered. */
    public static boolean contains(String id, String revision) {
        return id != null && revision != null && !id.isBlank() && !revision.isBlank() && REGISTERED.contains(new Reference(id, revision));
    }
    /** Bind and validate all parameters before constructing topology, steps, assertions or workload. No provisioning.
     * The entry retains every canonical bound argument, defaults included. An unknown id or revision, or a missing,
     * unknown or invalid argument, is {@link IllegalArgumentException}. */
    public static Entry instantiate(String id, String revision, Map<String,String> arguments) {
        if (!contains(id,revision)) throw new IllegalArgumentException("unknown catalogue id or revision");
        if (enforcements(id) == 0) return instantiateRegistered(id, revision, arguments);
        var built = instantiateRegistered(id, Integer.toString(Integer.parseInt(revision) - enforcements(id)), arguments);
        var plan = built.actorWorkload().orElseThrow();
        var assertions = new ArrayList<>(built.scenario().assertions());
        var instructions = new ArrayList<>(built.instructions());
        if (ACTOR_READ_IDS.contains(id)) {
            if (assertions.stream().noneMatch(ActorReadOracle.class::isInstance)) assertions.add(ActorReadAdmission.oracle(plan).orElseThrow());
            instructions.add(READ_INSTRUCTION);
        }
        if (ACTOR_WIRE_IDS.contains(id)) {
            if (assertions.stream().noneMatch(ActorWireOracle.class::isInstance)) assertions.add(ActorWireAdmission.oracle(plan).orElseThrow());
            instructions.add(WIRE_INSTRUCTION);
        }
        var scenario = new Scenario(built.scenario().name(), built.scenario().cluster(), built.scenario().requirements(), built.scenario().steps(),
                assertions, built.scenario().deadline(), built.scenario().compatibility(), built.scenario().variants(), built.scenario().premises(), built.scenario().resolvedFrom());
        return new Entry(built.id(), revision, built.description(), new PortableScenario(scenario, Entry.contract(built.actorWorkload())), built.parameters(), built.arguments(),
                built.topic(), built.group(), built.phases(), instructions, built.nonIdempotentProducer(), built.maxClientTarget());
    }
    private static Entry instantiateRegistered(String id, String revision, Map<String,String> arguments) {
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
        if (OutageCatalogue.IDS.contains(id)) return OutageCatalogue.instantiate(id,revision,arguments);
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
        if (LiveGroupCatalogue.IDS.contains(id)) return LiveGroupCatalogue.instantiate(id,revision,arguments);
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
        if (RecipeCatalogue.contains(id, revision)) return RecipeCatalogue.instantiate(id, revision, arguments);
        return withRevision(instantiateRecipe(id, recipeRevision(id, revision), arguments), revision);
    }

    /** Enforcing revision to the recipe revision it builds on; the recipe is unchanged, the revision adds the readback obligation (#455). */
    private static final Map<String,Map<String,String>> ENFORCED = Map.of(
            PRODUCE, Map.of("5","1","6","2","7","3","8","4"),
            TRANSACTION, Map.of("3","1","4","2"),
            LEADER, Map.of("2","1"),
            ROUNDTRIP, Map.of("2","1"),
            APPLIED_TIMEOUT, Map.of("2","1"));
    private static String recipeRevision(String id, String revision) { return ENFORCED.getOrDefault(id, Map.of()).getOrDefault(revision, revision); }
    private static Entry withRevision(Entry e, String revision) {
        return e.revision().equals(revision) ? e : new Entry(e.id(), revision, e.description(), e.definition(), e.parameters(), e.arguments(),
                e.topic(), e.group(), e.phases(), e.instructions(), e.nonIdempotentProducer(), e.maxClientTarget());
    }
    private static Entry instantiateRecipe(String id, String revision, Map<String,String> arguments) {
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
    /** Every phase that declares a readback becomes a verdict-bearing obligation: the workload must report what it read (#455). */
    private static List<Assertion> withReadback(List<Assertion> assertions, List<Phase> phases) {
        var oracle = readbackOracle(phases);
        if (oracle.isEmpty()) return assertions;
        var all = new ArrayList<>(assertions);
        all.add(oracle.get());
        return List.copyOf(all);
    }
    /** The obligation every phase readback states, by zero-based phase position; empty when no phase declares one. */
    static Optional<ReadbackOracle> readbackOracle(List<Phase> phases) {
        var expected = new ArrayList<ReadbackOracle.Expected>();
        for (int i = 0; i < phases.size(); i++) {
            int index = i;
            phases.get(i).readback().ifPresent(r -> expected.add(new ReadbackOracle.Expected(index, r.isolation(),
                    r.records().stream().map(x -> new ReadbackOracle.ExpectedRecord(x.partition(), x.offset(), x.key(), x.value())).toList())));
        }
        return expected.isEmpty() ? Optional.empty() : Optional.of(new ReadbackOracle(expected));
    }
    private static List<String> withReadbackInstruction(List<String> instructions, List<Phase> phases) {
        if (phases.stream().noneMatch(p -> p.readback().isPresent())) return instructions;
        var all = new ArrayList<>(instructions);
        all.add("Readback is judged: for each phase that declares one (its zero-based position in the phase list), report the records you actually read through the SUT, "
                + "with partition, offset, key, value and isolation. Completing without that report, or with differing records, is never a pass.");
        return List.copyOf(all);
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
                Set.of(),steps,withReadback(assertions,phases),Duration.ofMinutes(3));
        return new Entry(id,revision,description,scenario,params,args,topic,group,phases,withReadbackInstruction(instructions,phases),false,Optional.empty());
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
        return new ExactLogOracle(WitnessRef.log(name),p,0,end,records);
    }
    private static ExactLogOracle exactRecords(String name,TopicPartition p,RecordInput... inputs) {
        List<StateValue.LogRecord> records = new ArrayList<>();
        for (int i=0;i<inputs.length;i++) {
            var record = inputs[i];
            records.add(new StateValue.LogRecord(i,record.key()==null?null:record.key().getBytes(StandardCharsets.UTF_8),record.value().getBytes(StandardCharsets.UTF_8)));
        }
        return new ExactLogOracle(WitnessRef.log(name),p,0,inputs.length,records);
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
                Set.of(),steps,withReadback(assertions,phases),Duration.ofMinutes(3));
        return new Entry(id,"1",description,scenario,params,args,topic,group,phases,withReadbackInstruction(List.of(description),phases),nonIdempotent, PARTIAL_COMMIT.equals(id) ? Optional.of(KafkaTarget.of(3,8)) : Optional.empty());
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
        assertions.add(new ExactLogOracle(WitnessRef.log("records"),p,0,offset,expected));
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
