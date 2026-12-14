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
    public enum WorkloadForm { NONE, EXTERNAL, ACTOR_PLAN }

    /**
     * Unbound catalogue metadata: the recipe's description, its parameters and the form of workload it declares. Required
     * parameters need not have defaults, so a descriptor is not necessarily instantiable without arguments.
     */
    public record Descriptor(Reference reference, String description, List<Fragment.Parameter> parameters,
                             WorkloadForm workloadForm, List<SlotDescriptor> slots) {
        public Descriptor {
            Objects.requireNonNull(reference, "reference");
            Objects.requireNonNull(description, "description");
            parameters = List.copyOf(parameters);
            Objects.requireNonNull(workloadForm, "workloadForm");
            slots = List.copyOf(slots);
        }
    }

    /**
     * A place the revision's author offers for an additive extension, discoverable before anything is instantiated: its descriptive id and the
     * committed neutrality fixture that supports it. The interference footprint it covers and its anchor are part of the instantiated definition's
     * {@linkplain PortableScenario#slots() slots}, because they depend on the bound arguments (the topic).
     */
    public record SlotDescriptor(String id, String fixture) {
        public SlotDescriptor {
            Objects.requireNonNull(id, "id");
            Objects.requireNonNull(fixture, "fixture");
        }
    }

    /** One expected record at its actual Kafka offset, not its index in a visible record list. Null key is distinct from empty. */
    public record ExpectedRecord(int partition, long offset, String key, String value) {
        public ExpectedRecord {
            if (partition < 0 || offset < 0) throw new IllegalArgumentException("negative partition or offset");
            Objects.requireNonNull(value, "value");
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
                        String topic, String group, List<String> instructions) {
        public Entry(String id, String revision, String description, Scenario scenario,
                     List<Fragment.Parameter> parameters, Map<String,String> arguments, String topic, String group,
                     List<String> instructions) {
            this(id,revision,description,scenario,parameters,arguments,topic,group,instructions,Optional.empty());
        }
        public Entry(String id, String revision, String description, Scenario scenario,
                     List<Fragment.Parameter> parameters, Map<String,String> arguments, String topic, String group,
                     List<String> instructions, Optional<ActorWorkload> actorWorkload) {
            this(id, revision, description, new PortableScenario(statingJudged(scenario, actorWorkload), contract(actorWorkload)), parameters,
                    arguments, topic, group, instructions);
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
            if (assertions.stream().noneMatch(ClientOperationOracle.class::isInstance)) ClientOperationAdmission.oracle(plan.get()).ifPresent(assertions::add);
            if (assertions.size() == scenario.assertions().size()) return scenario;
            return new Scenario(scenario.name(), scenario.cluster(), scenario.requirements(), scenario.steps(), assertions, scenario.deadline(),
                    scenario.compatibility(), scenario.variants(), scenario.premises(), scenario.resolvedFrom());
        }
        public Entry {
            parameters = List.copyOf(parameters); arguments = Map.copyOf(arguments);
            instructions = List.copyOf(instructions);
            Objects.requireNonNull(definition);
            if (!definition.hasWorkload()) throw new IllegalArgumentException("catalogue requires an external workload");
            if (definition.actorPlan().isPresent() && !definition.actorPlan().orElseThrow().topic().equals(topic))
                throw new IllegalArgumentException("actor workload must match the recipe topic");
        }
        /** The insertion slots the revision declares, by descriptive id: where {@link ScenarioExtension#named(String)} may add an independent read. */
        public List<InsertionSlot> slots() { return definition.slots(); }
        public Scenario scenario() { return definition.scenario(); }
        public Optional<ActorWorkload> actorWorkload() { return definition.actorPlan(); }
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
    /**
     * Typed plans that send records (Produce, SeedRecord) are registered only as the revision that judges the outcome the client reports for each
     * send (#525, S13): one revision after the one that judged the reads and the exact-wire responses, or after the recipe's own where the entry
     * declares neither. The recipe is unchanged; the earlier revision, which did not state what each send must have done, is retired. A test holds this
     * set equal to the typed entries that send. The recipes of {@link RecipeCatalogue} state their revision themselves.
     */
    private static final Set<String> ACTOR_SEND_IDS = Set.of(
            "admin.not-controller-recovery", "client.broker-incarnation-recovery", "client.broker-retirement-recovery",
            "client.native-version-broker-roll", "client.new-broker-discovery", "client.throttle-response-and-recovery",
            "consumer.applied-commit-timeout-retained", "consumer.classic-wire-lifecycle", "consumer.commit-coordinator-loading",
            "consumer.commit-unavailable-isolation", "consumer.concurrent-produce-poll", "consumer.cooperative-member-churn",
            "consumer.coordinator-loading-retained", "consumer.coordinator-move-commit", "consumer.coordinator-move-fetch",
            "consumer.coordinator-move-join", "consumer.coordinator-move-leave", "consumer.coordinator-move-sync",
            "consumer.coordinator-outage-expiry", "consumer.coordinator-unavailable-rediscovery", "consumer.duplicate-static-fencing",
            "consumer.explicit-member-leave", "consumer.group-authorization-retained", "consumer.group-retention-disconnected",
            "consumer.isolated-coordinator-move", "consumer.live-illegal-generation", "consumer.live-rebalance-in-progress",
            "consumer.live-unknown-member", "consumer.membership-errors-then-move", "consumer.mixed-coordinator-discovery",
            "consumer.mixed-offset-fetch", "consumer.native-broker-outage", "consumer.native-classic-lifecycle", "consumer.native-coordinator-move",
            "consumer.static-member-intervention", "consumer.subscription-all-partitions", "fetch.abandoned-native-poll",
            "fetch.compaction-offset-gaps", "fetch.concurrent-reader-sessions", "fetch.fenced-epoch-relay", "fetch.future-epoch-relay",
            "fetch.held-response-leader-move", "fetch.latest-offset-election", "fetch.live-fenced-epoch", "fetch.live-inconsistent-topic-id",
            "fetch.live-unknown-topic-id", "fetch.retention-mid-read", "fetch.retention-reset-policy", "fetch.sequential-reader-sessions",
            "fetch.session-epoch-recovery", "fetch.session-id-recovery", "fetch.session-partition-move", "fetch.session-pause-resume",
            "fetch.session-reuse", "fetch.session-topic-id-recovery", "fetch.successor-fresh-session", "fetch.triggered-leader-move",
            "fetch.truncation-reset-policy", "metadata.absent-leader-recovery", "metadata.auto-create-transient", "metadata.election-window",
            "metadata.leader-epoch-history", "metadata.leader-unavailable-recovery", "metadata.offline-replica-routing",
            "metadata.topic-incarnation", "produce.acks-all-idempotent-rolls", "produce.acks-all-plain-rolls",
            "produce.after-append-replica-shortfall", "produce.before-apply-disconnect-idempotent", "produce.before-apply-disconnect-plain",
            "produce.compressed-leader-roll-gzip", "produce.compressed-leader-roll-lz4", "produce.compressed-leader-roll-snappy",
            "produce.compressed-leader-roll-zstd", "produce.crash-after-apply-election", "produce.duplicate-sequence-relay",
            "produce.existing-client-leader-move", "produce.first-init-loss-unknown-id", "produce.graceful-leader-restart",
            "produce.held-head-pipeline", "produce.inflight-backend-disconnect", "produce.invalid-epoch-recovery",
            "produce.leader-outage-bootstrap-up", "produce.leader-recovery-intervention", "produce.native-all-broker-outage",
            "produce.native-broker-outage", "produce.oversized-terminal", "produce.repeated-leader-flips", "produce.sequence-error-route-stability",
            "produce.stale-leader-answer", "produce.unknown-producer-recovery", "transaction.abortable-end-recovery",
            "transaction.abortable-produce-recovery", "transaction.acknowledged-abort-finality", "transaction.broker-timeout-recovery",
            "transaction.classic-coordinator-move", "transaction.classic-offset-atomicity", "transaction.classic-protocol-order",
            "transaction.competing-producer-fencing", "transaction.concurrent-transactions-retry", "transaction.coordinator-discovery",
            "transaction.coordinator-restart-abort", "transaction.coordinator-restart-atomicity", "transaction.end-abort-response-loss",
            "transaction.end-commit-response-loss", "transaction.group-coordinator-move-atomicity", "transaction.implicit-offset-atomicity",
            "transaction.implicit-protocol-order", "transaction.invalid-epoch-end", "transaction.invalid-epoch-enrol",
            "transaction.invalid-state-end", "transaction.invalid-state-enrol", "transaction.leader-crash-atomicity",
            "transaction.multi-partition-leader-move", "transaction.native-produce-identity", "transaction.producer-fenced-end",
            "transaction.producer-fenced-enrol", "transaction.rejected-end-reuse", "transaction.unknown-producer-recovery");
    /**
     * Typed plans that begin, end or abandon a transaction (BeginTransaction, EndTransaction, AbandonTransaction) are registered only as the revision
     * that judges what the client reports for each of those operations (#525, S14), one revision after the one that judged their sends: the recipe is
     * unchanged and the earlier revision, which left the transition to the independent evidence alone, is retired. A test holds this set equal to the typed
     * entries that move a transaction (the recipe {@link RecipeCatalogue} states its own revision).
     */
    private static final Set<String> ACTOR_TRANSACTION_IDS = Set.of(
            "transaction.abortable-end-recovery", "transaction.abortable-produce-recovery", "transaction.acknowledged-abort-finality",
            "transaction.broker-timeout-recovery", "transaction.classic-coordinator-move", "transaction.classic-offset-atomicity",
            "transaction.classic-protocol-order", "transaction.competing-producer-fencing", "transaction.concurrent-transactions-retry",
            "transaction.coordinator-restart-abort", "transaction.coordinator-restart-atomicity", "transaction.end-abort-response-loss",
            "transaction.end-commit-response-loss", "transaction.enrol-response-loss", "transaction.group-coordinator-move-atomicity",
            "transaction.implicit-offset-atomicity", "transaction.implicit-protocol-order", "transaction.init-response-loss",
            "transaction.invalid-epoch-end", "transaction.invalid-epoch-enrol", "transaction.invalid-state-end", "transaction.invalid-state-enrol",
            "transaction.leader-crash-atomicity", "transaction.multi-partition-leader-move", "transaction.native-produce-identity",
            "transaction.producer-fenced-end", "transaction.producer-fenced-enrol", "transaction.rejected-end-reuse",
            "transaction.unknown-producer-recovery");
    static final String TRANSACTION_INSTRUCTION = "Transactions are judged: for each BeginTransaction, EndTransaction and AbandonTransaction action of the plan, report the transition you actually made "
            + "(the producer identity you held where your client exposes it, whether you committed or aborted, and the error you saw if it did not complete). "
            + "A transition that failed is reported as failed, never omitted; a run in which a transition was required to complete and did not is Failed, and one with no report is never a pass.";
    /**
     * The entries that state a coordinator placement, a coordinator movement, a closed transaction or the members of a group (#525, S19) are registered
     * only as the revision that states it as a generic state invariant, one revision after the one that used a specialised oracle for it. The
     * recipes build the invariants themselves, so unlike the sets above this adds no obligation: the revision records that the definition, and with it
     * its digest, changed. The earlier revision is retired and no longer registered. A test holds this set equal to the entries that state such a fact.
     */
    private static final Set<String> STATE_FACT_IDS = Set.of(
            "consumer.coordinator-move-join", "consumer.coordinator-move-sync", "consumer.coordinator-move-leave", "consumer.classic-wire-lifecycle",
            "consumer.group-authorization-retained", "consumer.applied-commit-timeout-retained", "consumer.static-member-intervention",
            "consumer.commit-coordinator-loading", "consumer.membership-errors-then-move", "transaction.coordinator-discovery",
            "consumer.mixed-coordinator-discovery", "coordinator.ordered-directory-batches", "consumer.group-capacity-retained",
            "consumer.late-join-after-removal", "consumer.retired-generation-late-heartbeat", "transaction.leader-crash-atomicity",
            "transaction.coordinator-restart-atomicity", "transaction.coordinator-restart-abort", "consumer.duplicate-static-fencing",
            "consumer.coordinator-outage-expiry");
    static final String SEND_INSTRUCTION ="Sends are judged: for each Produce and SeedRecord action of the plan, and for each AwaitAcks that drains records queued with QueueProduce (whose receipt is that of the await, one acknowledgement per queued record in the order queued), report each record as you sent it (topic, partition, key, value) and either the offset it was acknowledged at or the error you saw. "
            + "A send that failed is reported as failed, never omitted or retried silently; a run in which a send was required to be acknowledged and was not is Failed, and one with no report is never a pass.";
    static final String READ_INSTRUCTION = "Reads are judged: for each read action of the plan, report the records you actually read through the SUT (topic, partition, offset, key, value) "
            + "under the declared isolation. A window is read for its whole declared duration. Completing without that report, or with differing records, is never a pass.";
    static final String WIRE_INSTRUCTION = "Exact-wire responses are judged: for each exact-wire request of the plan (Produce, ListOffsets, partition read, group, transaction or routing request), "
            + "report the Kafka error code(s) of the response you actually received and, where the response answers an offset, that offset. "
            + "Completing without that report, or with a differing response, is never a pass.";
    /**
     * The entries whose actions no longer embed the response they expect and whose definitions state it instead (#525, S21) are registered only as the
     * revision that does, one revision after the one whose digest named the expectation inside the request. The recipes build the statements themselves, so
     * like {@link #STATE_FACT_IDS} this adds no obligation: it records that the definition, and with it its digest, changed, and the earlier revision is retired.
     */
    private static final Set<String> EXPECTATION_IDS = Set.of(
            "coordinator.ordered-directory-batches", "transaction.coordinator-discovery",
            "produce.after-append-replica-shortfall", "produce.duplicate-sequence-relay", "consumer.coordinator-move-join",
            "consumer.coordinator-move-sync", "consumer.coordinator-move-commit", "consumer.coordinator-move-fetch",
            "consumer.coordinator-move-leave", "consumer.classic-wire-lifecycle", "consumer.coordinator-loading-retained",
            "consumer.coordinator-unavailable-rediscovery", "consumer.group-authorization-retained", "consumer.applied-commit-timeout-retained",
            "transaction.wire-commit-abort-continuity", "transaction.wire-repeated-abort", "transaction.wire-competing-sockets",
            "transaction.wire-unknown-producer-reinit", "transaction.wire-wrong-epoch-recovery", "transaction.wire-fenced-end-relay",
            "fetch.fenced-epoch-relay", "fetch.future-epoch-relay", "consumer.transactional-offset-stability",
            "consumer.mixed-coordinator-discovery", "consumer.mixed-offset-fetch", "fetch.triggered-leader-move",
            "produce.replica-shortfall-before-apply", "consumer.group-capacity-retained", "transaction.overlapping-init-fencing",
            "consumer.departed-offset-commit", "metadata.topic-incarnation", "consumer.late-join-after-removal",
            "consumer.retired-generation-late-heartbeat", "fetch.live-fenced-epoch", "fetch.retention-reset-policy",
            "fetch.retention-mid-read");
    /**
     * The entries whose client operations no longer embed the answer they expect (#525, S21, second tranche: native offset lookups, member and offset requests,
     * epoch lookups, exact Metadata, topic administration, throttle probes, batched Produce, Produce attempts, commit attempts and consumer errors) and whose
     * definitions state it in an action answer assertion are registered only as the revision that does, one revision after the revision that named the answer
     * inside the request; the earlier revision is retired.
     */
    private static final Set<String> ACTION_ANSWER_IDS = Set.of(
            "admin.expand-alter-topic", "admin.multi-resource-create-topics", "admin.multi-resource-delete-topics",
            "admin.not-controller-recovery", "admin.validate-only", "client.throttle-response-and-recovery",
            "consumer.departed-offset-commit", "consumer.duplicate-static-fencing", "consumer.group-retention-disconnected",
            "consumer.isolated-coordinator-move", "consumer.late-join-after-removal", "consumer.native-broker-outage",
            "consumer.retired-generation-late-heartbeat", "fetch.compaction-offset-gaps", "metadata.absent-leader-recovery",
            "metadata.auto-create-transient", "metadata.broker-directory-omission", "metadata.deleted-subscription-topic",
            "metadata.election-window", "metadata.leader-epoch-history", "metadata.missing-topic-bounded",
            "metadata.offline-replica-routing", "metadata.partition-growth-live-clients", "metadata.pipeline-fifo",
            "metadata.pipeline-isolation", "metadata.topic-incarnation", "produce.delivery-timeout-outage",
            "produce.graceful-leader-restart", "produce.invalid-epoch-recovery", "produce.leader-outage-bootstrap-up",
            "produce.mixed-topic-outcomes", "produce.native-all-broker-outage", "produce.native-broker-outage",
            "produce.oversized-terminal", "produce.replica-shortfall-before-apply", "produce.spurious-unknown-topic",
            "produce.topic-authorization-isolation", "produce.two-topic-leader-move", "transaction.abortable-end-recovery",
            "transaction.abortable-produce-recovery", "transaction.broker-timeout-recovery", "transaction.classic-coordinator-move",
            "transaction.competing-producer-fencing", "transaction.invalid-epoch-end", "transaction.invalid-epoch-enrol",
            "transaction.invalid-state-end", "transaction.invalid-state-enrol", "transaction.producer-fenced-end",
            "transaction.producer-fenced-enrol", "transaction.rejected-end-reuse");
    /**
     * The entries whose plans hold data reads and are registered through the generic revision shift (#525, S21, third tranche: the read input model; the typed recipes of
     * {@link RecipeCatalogue} move their own revision). A read asks for a topic, a partition, an isolation, an extent and a
     * duration and no longer holds the records, values or visibility it expects: the definition's read assertion states them. Such an entry is registered only as the
     * revision whose reads are inputs, one revision after the revision whose requests held their expectations; the earlier revision is retired.
     */
    private static final Set<String> READ_INPUT_IDS = Set.of("transaction.rejected-end-reuse",  "fetch.fenced-epoch-relay", "fetch.future-epoch-relay",
            "metadata.absent-leader-recovery", "metadata.broker-directory-omission",
            "produce.acknowledgment-modes", "produce.after-append-replica-shortfall", "produce.before-apply-disconnect-idempotent", "produce.before-apply-disconnect-plain",
            "produce.compressed-leader-roll-gzip", "produce.compressed-leader-roll-lz4", "produce.compressed-leader-roll-snappy",
            "produce.compressed-leader-roll-zstd", "produce.delivery-timeout-outage", "produce.existing-client-leader-move",
            "produce.held-head-pipeline", "produce.inflight-backend-disconnect", "produce.invalid-epoch-recovery", "produce.leader-recovery-intervention", "produce.oversized-terminal",
            "produce.replica-shortfall-before-apply", "produce.sequence-error-route-stability", "produce.spurious-unknown-topic",
            "produce.stale-leader-answer", "produce.topic-authorization-isolation", "produce.two-topic-leader-move",
            "transaction.abortable-end-recovery", "transaction.abortable-produce-recovery", "transaction.acknowledged-abort-finality",
            "transaction.broker-timeout-recovery", "transaction.classic-coordinator-move", "transaction.classic-offset-atomicity",
            "transaction.classic-protocol-order", "transaction.competing-producer-fencing",
            "transaction.concurrent-transactions-retry", "transaction.coordinator-restart-abort", "transaction.coordinator-restart-atomicity",
            "transaction.end-abort-response-loss", "transaction.end-commit-response-loss", "transaction.enrol-response-loss",
            "transaction.group-coordinator-move-atomicity", "transaction.implicit-offset-atomicity", "transaction.implicit-protocol-order",
            "transaction.init-response-loss", "transaction.invalid-epoch-end", "transaction.invalid-epoch-enrol",
            "transaction.invalid-state-end", "transaction.invalid-state-enrol", "transaction.leader-crash-atomicity",
            "transaction.multi-partition-leader-move", "transaction.native-produce-identity", "transaction.overlapping-init-fencing",
            "transaction.producer-fenced-end", "transaction.producer-fenced-enrol", "transaction.unknown-producer-recovery",
            "transaction.wire-commit-abort-continuity", "transaction.wire-competing-sockets", "transaction.wire-fenced-end-relay",
            "transaction.wire-repeated-abort", "transaction.wire-unknown-producer-reinit", "transaction.wire-wrong-epoch-recovery");
    /**
     * The entries that declared an operation whose observation no assertion judged (#525, S21, the mandatory-judgment contract of {@link OperationJudgment}: the
     * group coordinator bindings of the group-capacity recipe, which no assertion stated anything of) and now state it explicitly, as observed only, are registered
     * only as the revision that does, one revision after the revision that left the operation unjudged; the earlier revision is retired.
     */
    private static final Set<String> MANDATORY_JUDGMENT_IDS = Set.of("consumer.group-capacity-retained");
    /**
     * The entries whose awaits, quiet intervals, staged offsets, finalized features, timed Produces and stable offset fetches no longer embed or imply what they must show and whose definitions state it as an action answer instead (#525, S21, fourth tranche) are registered only as the revision that does, one revision after the one whose admission judged it; the earlier revision is retired.
     */
    private static final Set<String> OUTCOME_ANSWER_IDS = Set.of(
            "client.throttle-response-and-recovery",
            "consumer.transactional-offset-stability",
            "metadata.concurrent-auto-create",
            "metadata.create-after-discovery",
            "metadata.pipeline-fifo",
            "produce.acks-all-idempotent-rolls",
            "produce.acks-all-plain-rolls",
            "produce.crash-after-apply-election",
            "produce.first-init-loss-unknown-id",
            "produce.held-head-pipeline",
            "produce.repeated-leader-flips",
            "produce.stale-leader-answer",
            "transaction.abortable-end-recovery",
            "transaction.abortable-produce-recovery",
            "transaction.enrol-response-loss",
            "transaction.implicit-offset-atomicity",
            "transaction.implicit-protocol-order",
            "transaction.init-response-loss",
            "transaction.leader-crash-atomicity");
    /**
     * The entries whose raw-Produce awaits, transaction initialization awaits, acknowledgment probes, resolutions and keyed Produces no longer embed what they must show and whose definitions state it instead (#525, S21, fourth tranche) are registered only as the revision that does, one revision after the one whose request or admission judged it; the earlier revision is retired.
     */
    private static final Set<String> SEPARATED_OUTCOME_IDS = Set.of(
            "metadata.partition-growth-live-clients",
            "produce.acknowledgment-modes",
            "produce.inflight-backend-disconnect",
            "transaction.coordinator-restart-atomicity",
            "transaction.group-coordinator-move-atomicity",
            "transaction.leader-crash-atomicity",
            "transaction.overlapping-init-fencing",
            "transaction.unknown-producer-recovery");
    /**
     * The entries whose polls, awaits, observations of a group member and external readbacks no longer embed what they must have returned or seen, and whose definitions state it as an
     * action answer instead (#525, S21, fifth tranche: the observations that poll or wait until a condition), are registered only as the revision that does, one revision after the one
     * whose request named the records, values, errors or ownership it expected; the earlier revision is retired.
     */
    private static final Set<String> OBSERVATION_IDS = Set.of(
            "client.broker-incarnation-recovery",
            "client.broker-retirement-recovery",
            "client.java37-broker-roll",
            "client.java4-broker-roll",
            "client.librdkafka-broker-roll",
            "client.native-version-broker-roll",
            "client.new-broker-discovery",
            "client.sarama-broker-roll",
            "consumer.commit-coordinator-loading",
            "consumer.commit-unavailable-isolation",
            "consumer.cooperative-member-churn",
            "consumer.coordinator-move-fetch",
            "consumer.coordinator-outage-expiry",
            "consumer.duplicate-static-fencing",
            "consumer.explicit-member-leave",
            "consumer.group-retention-disconnected",
            "consumer.isolated-coordinator-move",
            "consumer.live-illegal-generation",
            "consumer.live-rebalance-in-progress",
            "consumer.live-unknown-member",
            "consumer.membership-errors-then-move",
            "consumer.native-broker-outage",
            "consumer.native-classic-lifecycle",
            "consumer.native-coordinator-move",
            "consumer.static-member-intervention",
            "consumer.subscription-all-partitions",
            "fetch.abandoned-native-poll",
            "fetch.compaction-offset-gaps",
            "fetch.concurrent-reader-sessions",
            "fetch.held-response-leader-move",
            "fetch.latest-offset-election",
            "fetch.live-fenced-epoch",
            "fetch.live-inconsistent-topic-id",
            "fetch.live-unknown-topic-id",
            "fetch.retention-mid-read",
            "fetch.retention-reset-policy",
            "fetch.sequential-reader-sessions",
            "fetch.session-epoch-recovery",
            "fetch.session-id-recovery",
            "fetch.session-partition-move",
            "fetch.session-pause-resume",
            "fetch.session-reuse",
            "fetch.session-topic-id-recovery",
            "fetch.successor-fresh-session",
            "fetch.triggered-leader-move",
            "fetch.truncation-reset-policy",
            "metadata.concurrent-auto-create",
            "metadata.create-after-discovery",
            "metadata.deleted-subscription-topic",
            "metadata.leader-unavailable-recovery",
            "metadata.offline-replica-routing",
            "metadata.topic-incarnation",
            "produce.crash-after-apply-election",
            "produce.graceful-leader-restart",
            "produce.native-all-broker-outage",
            "produce.native-broker-outage",
            "transaction.classic-offset-atomicity",
            "transaction.group-coordinator-move-atomicity",
            "transaction.implicit-offset-atomicity");
    /**
     * The entries that count the requests of an API that name a partition between two witnessed frontiers (#525, S19b) state it with the generic
     * count scoped to the partition and bounded by a range, and are registered only as the revision that does, one revision after the one that used
     * the specialised partition request window oracle, which no longer exists. The recipes build the count themselves, so this adds no obligation: the
     * revision records that the definition, and with it its digest, changed. The earlier revision is retired. A test holds this set equal to the entries
     * that state such a count.
     */
    private static final Set<String> PARTITION_COUNT_IDS = Set.of(
            "fetch.abandoned-native-poll",
            "produce.after-append-replica-shortfall",
            "produce.duplicate-sequence-relay",
            "produce.held-head-pipeline",
            "produce.invalid-epoch-recovery",
            "produce.leader-outage-bootstrap-up",
            "produce.mixed-topic-outcomes",
            "transaction.competing-producer-fencing");
    /**
     * The entries whose recovery of a transaction reprocesses the input (a recovery that names no record of its own) and so state, in an action answer
     * assertion, the record it must have consumed (#525, S21, owner review of the ninth tranche): comparing it with the request's input is the definition's
     * judgment (a validly attributed receipt for another record is Failed), no longer an admission rule that ended the run INVALID. They are registered only as
     * the revision that states it, one revision after the one that left the comparison to admission; the earlier revision is retired. A test holds this set equal
     * to the entries that plan such a recovery.
     */
    private static final Set<String> RECOVERY_JUDGMENT_IDS = Set.of("transaction.group-coordinator-move-atomicity");
    /**
     * The entries whose recovery of a transaction no longer carries, in its request, the record it must have consumed (#525, S21, twelfth tranche): the request holds the
     * value to write only, and the record it must have consumed is stated once, by the definition's processed input answer. One revision after the one whose request
     * still held it; that revision is retired.
     */
    private static final Set<String> RECOVERY_REQUEST_INPUT_REMOVED_IDS = Set.of("transaction.group-coordinator-move-atomicity");
    /**
     * The entries whose plan has a window read that names an independent log witness (#525, S23: one read receipt). The comparison of that window with the witness was added
     * to the verdict by the engine and stated by no assertion of the definition; the definition now states it in an {@code ActorReadAssertion}, which the request that names the
     * witness requires. They are registered only as the revision that states it, one revision after the one whose definition left it implicit; the earlier revision is retired.
     * A test holds this set equal to the entries whose plan has such a window.
     */
    private static final Set<String> WINDOW_AGREEMENT_IDS = Set.of(
            "metadata.broker-directory-omission",
            "produce.acknowledgment-modes",
            "produce.delivery-timeout-outage",
            "produce.inflight-backend-disconnect",
            "produce.invalid-epoch-recovery",
            "produce.replica-shortfall-before-apply",
            "produce.spurious-unknown-topic",
            "produce.topic-authorization-isolation",
            "produce.two-topic-leader-move",
            "transaction.coordinator-restart-atomicity",
            "transaction.group-coordinator-move-atomicity",
            "transaction.leader-crash-atomicity",
            "transaction.unknown-producer-recovery");
    /**
     * The entries whose plan drains queued sends with an {@code AwaitAcks} (#525, S23: one acknowledgement receipt). The acknowledgement of a queued send was a control-lane
     * observation judged by a bespoke answer of the await ({@code AllAcknowledged}); it is now the receipt every send has and the definition states its outcome with the one
     * {@link ClientOperationOracle}, which the await requires. They are registered only as the revision that states it, one revision after the one whose definition judged the
     * drain with the bespoke answer; the earlier revision is retired. A test holds this set equal to the entries whose plan has such an await.
     */
    private static final Set<String> QUEUED_ACKNOWLEDGEMENT_IDS = Set.of(
            "metadata.concurrent-auto-create",
            "metadata.create-after-discovery",
            "produce.acks-all-idempotent-rolls",
            "produce.acks-all-plain-rolls",
            "produce.crash-after-apply-election",
            "produce.first-init-loss-unknown-id",
            "produce.held-head-pipeline",
            "produce.repeated-leader-flips",
            "produce.stale-leader-answer",
            "transaction.enrol-response-loss",
            "transaction.init-response-loss",
            "transaction.leader-crash-atomicity");
    /**
     * The entries whose answer statements are now compiled from the operations they are stated beside (#525, S23h: unified operation and statement authoring), so the
     * assertion lists them in the order of the plan's operations. The statements, their action identities and their number are those of the earlier revision; only the
     * order of the list differs (the earlier revision listed the Produce attempts and the Metadata refusal before the two polls, the plan interleaves them), which is part of
     * the digest. The earlier revision is retired.
     */
    private static final Set<String> ANSWER_ORDER_IDS = Set.of(
            "metadata.deleted-subscription-topic");
    private static int enforcements(String id) {
        return (ACTOR_READ_IDS.contains(id) ? 1 : 0) + (ACTOR_WIRE_IDS.contains(id) ? 1 : 0) + (ACTOR_SEND_IDS.contains(id) ? 1 : 0) + (ACTOR_TRANSACTION_IDS.contains(id) ? 1 : 0)
                + (STATE_FACT_IDS.contains(id) ? 1 : 0) + (EXPECTATION_IDS.contains(id) ? 1 : 0) + (ACTION_ANSWER_IDS.contains(id) ? 1 : 0) + (MANDATORY_JUDGMENT_IDS.contains(id) ? 1 : 0) + (READ_INPUT_IDS.contains(id) ? 1 : 0) + (OUTCOME_ANSWER_IDS.contains(id) ? 1 : 0) + (SEPARATED_OUTCOME_IDS.contains(id) ? 1 : 0) + (OBSERVATION_IDS.contains(id) ? 1 : 0) + (PARTITION_COUNT_IDS.contains(id) ? 1 : 0) + (RECOVERY_JUDGMENT_IDS.contains(id) ? 1 : 0) + (RECOVERY_REQUEST_INPUT_REMOVED_IDS.contains(id) ? 1 : 0) + (CatalogueSlots.IDS.contains(id) ? 1 : 0) + (WINDOW_AGREEMENT_IDS.contains(id) ? 1 : 0) + (QUEUED_ACKNOWLEDGEMENT_IDS.contains(id) ? 1 : 0) + (ANSWER_ORDER_IDS.contains(id) ? 1 : 0);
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
            var form = entry.actorWorkload().isPresent() ? WorkloadForm.ACTOR_PLAN : WorkloadForm.EXTERNAL;
            return new Descriptor(reference, entry.description(), entry.parameters(), form, CatalogueSlots.descriptors(entry));
        }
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
                && fresh.instructions().equals(entry.instructions())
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
        return CatalogueSlots.declare(instantiateWithoutSlots(id, revision, arguments));
    }
    private static Entry instantiateWithoutSlots(String id, String revision, Map<String,String> arguments) {
        if (!contains(id,revision)) throw new IllegalArgumentException("unknown catalogue id or revision");
        if (enforcements(id) == 0) return instantiateRegistered(id, revision, arguments);
        var built = instantiateRegistered(id, Integer.toString(Integer.parseInt(revision) - enforcements(id)), arguments);
        if (!ACTOR_READ_IDS.contains(id) && !ACTOR_WIRE_IDS.contains(id) && !ACTOR_SEND_IDS.contains(id) && !ACTOR_TRANSACTION_IDS.contains(id) && !QUEUED_ACKNOWLEDGEMENT_IDS.contains(id)) {
            return new Entry(built.id(), revision, built.description(), built.definition(), built.parameters(), built.arguments(), built.topic(), built.group(), built.instructions());
        }
        var plan = built.actorWorkload().orElseThrow();
        var assertions = new ArrayList<>(built.scenario().assertions());
        var instructions = new ArrayList<>(built.instructions());
        if (ACTOR_READ_IDS.contains(id)) {
            instructions.add(READ_INSTRUCTION);
        }
        if (ACTOR_WIRE_IDS.contains(id)) {
            instructions.add(WIRE_INSTRUCTION);
        }
        if (ACTOR_SEND_IDS.contains(id) || QUEUED_ACKNOWLEDGEMENT_IDS.contains(id)) {
            if (assertions.stream().noneMatch(ClientOperationOracle.class::isInstance)) assertions.add(ClientOperationAdmission.oracle(plan).orElseThrow());
            if (!instructions.contains(SEND_INSTRUCTION)) instructions.add(SEND_INSTRUCTION);
        }
        if (ACTOR_TRANSACTION_IDS.contains(id)) {
            if (assertions.stream().noneMatch(ClientOperationOracle.class::isInstance)) assertions.add(ClientOperationAdmission.oracle(plan).orElseThrow());
            instructions.add(TRANSACTION_INSTRUCTION);
        }
        var scenario = new Scenario(built.scenario().name(), built.scenario().cluster(), built.scenario().requirements(), built.scenario().steps(),
                assertions, built.scenario().deadline(), built.scenario().compatibility(), built.scenario().variants(), built.scenario().premises(), built.scenario().resolvedFrom());
        return new Entry(built.id(), revision, built.description(), new PortableScenario(scenario, Entry.contract(built.actorWorkload())), built.parameters(), built.arguments(),
                built.topic(), built.group(), instructions);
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
        throw new IllegalArgumentException("unknown catalogue id or revision");
    }
}
