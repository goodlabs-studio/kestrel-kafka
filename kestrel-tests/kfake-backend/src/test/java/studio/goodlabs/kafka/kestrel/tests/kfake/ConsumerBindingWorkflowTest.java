// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.KfakeBackendProvider;
import studio.goodlabs.kafka.kestrel.adapters.kafkaactors.KafkaActorExecutorProvider;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.OperationBinding;
import studio.goodlabs.kafka.kestrel.api.RunPolicy;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.Arguments;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;

/**
 * The consumer-bound qualification of the read, poll and commit families on the Java surface (#525, S21): a team's consumer application
 * ({@link ConsumerClientBinding}: a directly assigned consumer, a member of a consumer group, a publisher, an offset-lookup over protocol frames) is handed
 * catalogue recipes that use those operations through the public facade and performs them for real. The Go reference binding's consumer client is held to the
 * same judgments over the remote surface by the equivalence fixtures ({@link RemoteBindingEquivalenceTest}).
 *
 * <p>The negative controls: a consumer that reports nothing is {@code Invalid}; one that does not poll yet reports a poll, or reports every offset shifted,
 * is {@code Failed} on the answer the definition states and the log the engine reads from the broker; one whose observed-only declaration has had its receipts
 * removed is refused.
 */
class ConsumerBindingWorkflowTest {
    private static final Duration BOUND = Duration.ofMinutes(3);
    private static final RunPolicy JUDGED = RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);

    /** A directly assigned consumer that resets by a policy, polls, and asks the broker for the offsets of the log, over protocol frames. */
    static final Catalogue.Reference RETENTION = new Catalogue.Reference("fetch.retention-reset-policy", "5");
    /** A member of a consumer group that consumes, commits and leaves. */
    static final Catalogue.Reference LIFECYCLE = new Catalogue.Reference("consumer.native-classic-lifecycle", "3");
    /** An exact Produce request refused by the broker after it was applied, on the connection to the leader, beside the application's own publisher and a read of the log. */
    static final Catalogue.Reference SHORTFALL = new Catalogue.Reference("produce.after-append-replica-shortfall", "7");
    static final Catalogue.Reference DUPLICATE = new Catalogue.Reference("produce.duplicate-sequence-relay", "5");
    /** A stale and a future leader epoch on an exact name-addressed Fetch (and ListOffsets), relayed from the actual leader, and a normal consumer's read of the record afterwards. */
    static final Catalogue.Reference FENCED_EPOCH = new Catalogue.Reference("fetch.fenced-epoch-relay", "6");
    static final Catalogue.Reference FUTURE_EPOCH = new Catalogue.Reference("fetch.future-epoch-relay", "6");
    /** The native administration client: one multi-resource CreateTopics, DeleteTopics, a CreatePartitions and an IncrementalAlterConfigs, and the recovery from NOT_CONTROLLER. */
    static final Catalogue.Reference CREATE_TOPICS = new Catalogue.Reference("admin.multi-resource-create-topics", "2");
    static final Catalogue.Reference DELETE_TOPICS = new Catalogue.Reference("admin.multi-resource-delete-topics", "2");
    static final Catalogue.Reference EXPAND_TOPIC = new Catalogue.Reference("admin.expand-alter-topic", "2");
    static final Catalogue.Reference NOT_CONTROLLER = new Catalogue.Reference("admin.not-controller-recovery", "3");
    /** Two members of one consumer group: the cooperative rebalance that revokes one partition of one member, and the explicit leave that hands every partition to the one that stays. */
    static final Catalogue.Reference COOPERATIVE_CHURN = new Catalogue.Reference("consumer.cooperative-member-churn", "4");
    static final Catalogue.Reference MEMBER_LEAVE = new Catalogue.Reference("consumer.explicit-member-leave", "3");
    /** A classic transactional writer that speaks the transaction protocol itself: the commit and the abort on one identity, the refusals the broker gives a stale or a competing writer, and the recovery. */
    static final Catalogue.Reference TXN_CONTINUITY = new Catalogue.Reference("transaction.wire-commit-abort-continuity", "5");
    static final Catalogue.Reference TXN_REPEATED_ABORT = new Catalogue.Reference("transaction.wire-repeated-abort", "5");
    static final Catalogue.Reference TXN_COMPETING = new Catalogue.Reference("transaction.wire-competing-sockets", "5");
    static final Catalogue.Reference TXN_REINIT = new Catalogue.Reference("transaction.wire-unknown-producer-reinit", "5");
    static final Catalogue.Reference TXN_WRONG_EPOCH = new Catalogue.Reference("transaction.wire-wrong-epoch-recovery", "5");
    static final Catalogue.Reference TXN_FENCED_END = new Catalogue.Reference("transaction.wire-fenced-end-relay", "5");
    static final List<Catalogue.Reference> TRANSACTION_RECIPES = List.of(TXN_CONTINUITY, TXN_REPEATED_ABORT, TXN_COMPETING, TXN_REINIT, TXN_WRONG_EPOCH, TXN_FENCED_END);
    /**
     * A transactional group client: it consumes a seeded record of its input as a member of a group and writes what it made of it, the move of the group's coordinator on its offset commit
     * decides whether that transaction commits, and a fresh session under the same transactional identity reprocesses the input if it did not (S24b).
     */
    static final Catalogue.Reference GROUP_TRANSACTION = new Catalogue.Reference("transaction.group-coordinator-move-atomicity", "9");
    /**
     * A topic deleted and recreated under one name: the application asks the exact Metadata for its identity, addresses a Fetch by the retired and by the current identity, looks
     * up native offsets and keeps an identity pointer at each of the plan's two checkpoints (S24c). The managed executor performs no Fetch addressed by topic id, so this recipe is
     * qualified by {@link TopicIncarnationClientTest} and the equivalence fixtures and is not in {@link #RECIPES}, which are held against the managed executor's verdicts.
     */
    static final Catalogue.Reference TOPIC_INCARNATION = new Catalogue.Reference("metadata.topic-incarnation", "5");
    /**
     * A transactional id taken over while an older InitProducerId is held: the application starts the older initialization and leaves it outstanding, a second connection acquires the
     * same id and commits, the older answer is released and joined, and the identity it was issued is probed for the writes it must not authorize (S24c). Qualified by
     * {@link OverlappingInitClientTest} and the equivalence fixtures; the managed executor is not asked to agree (the recipe holds a response of the broker).
     */
    static final Catalogue.Reference OVERLAPPING_INIT = new Catalogue.Reference("transaction.overlapping-init-fencing", "6");
    /**
     * A transactional offset that stays pending: a classic group member joins and syncs, a transaction stages an offset for the group, the stable offset fetch is answered
     * UNSTABLE_OFFSET_COMMIT until the transaction ends and answers the committed offset after (S24c). Qualified by {@link TransactionalOffsetClientTest} and the equivalence fixtures.
     */
    static final Catalogue.Reference TRANSACTIONAL_OFFSET = new Catalogue.Reference("consumer.transactional-offset-stability", "4");
    /**
     * A transactional producer (S24d): a native producer under a transactional id begins, sends inside the transaction (one record at a time, or queued and awaited), resolves it within the
     * budgets it is given, settles what it could not commit and is recovered by a fresh producer under the same transactional id. The managed executor performs the same recipes, so each is held
     * against its verdicts like the recipes above.
     */
    static final Catalogue.Reference LEADER_CRASH = new Catalogue.Reference("transaction.leader-crash-atomicity", "9");
    static final Catalogue.Reference COORDINATOR_RESTART = new Catalogue.Reference("transaction.coordinator-restart-atomicity", "7");
    static final Catalogue.Reference COORDINATOR_RESTART_ABORT = new Catalogue.Reference("transaction.coordinator-restart-abort", "6");
    static final Catalogue.Reference UNKNOWN_PRODUCER = new Catalogue.Reference("transaction.unknown-producer-recovery", "6");
    /**
     * The recipes the Go application performs too (equivalence fixtures). The unknown-producer recovery asks that the commit not be retried, which franz-go cannot do per call, so the Go
     * application refuses it by name; the Java application qualifies it alone (see {@link #theUnknownProducerRecoveryIsPerformedByTheJavaApplicationWithTheVerdictOfTheManagedExecutor}).
     */
    static final List<Catalogue.Reference> PRODUCER_TRANSACTIONS = List.of(LEADER_CRASH, COORDINATOR_RESTART, COORDINATOR_RESTART_ABORT);
    /** Exactly the recipes the Java consumer application performs in this suite, and so the ones whose qualification {@link SuccessorQualificationTest} holds to recorded runs. */
    static final List<Catalogue.Reference> RECIPES = java.util.stream.Stream.concat(
            List.of(RETENTION, LIFECYCLE, SHORTFALL, DUPLICATE, FENCED_EPOCH, FUTURE_EPOCH, DELETE_TOPICS, EXPAND_TOPIC, COOPERATIVE_CHURN, MEMBER_LEAVE, GROUP_TRANSACTION).stream(),
            java.util.stream.Stream.concat(TRANSACTION_RECIPES.stream(), PRODUCER_TRANSACTIONS.stream())).toList();

    private static ExecutionTarget target(SidecarProcess sidecar) { return new ExecutionTarget("kfake", Map.of("address", sidecar.address())); }

    private static List<AssertionResult> assertions(ScenarioOutcome outcome) {
        return outcome instanceof ScenarioOutcome.Passed p ? p.assertions() : outcome instanceof ScenarioOutcome.Failed f ? f.assertions() : List.of();
    }

    private static ScenarioOutcome bound(Kestrel kestrel, SidecarProcess sidecar, Catalogue.Reference recipe, OperationBinding binding) throws Exception {
        var entry = kestrel.catalogue().instantiate(recipe, Arguments.of());
        return kestrel.scenarios().run(ExecutionRequest.of(entry).on(target(sidecar)).policy(JUDGED).operations(binding), BOUND).scenario().outcome();
    }

    @Test void everyRecipeIsExecutableAndQualifiedByTheTeamsConsumerWithTheVerdictAndAssertionsOfTheManagedExecutor() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).actorExecutor(new KafkaActorExecutorProvider()).build()) {
            for (var recipe : RECIPES) {
                var entry = kestrel.catalogue().instantiate(recipe, Arguments.of());
                var binding = ExecutionRequest.of(entry).on(target(sidecar)).policy(JUDGED).operations(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE));
                assertThat(kestrel.scenarios().preflight(binding).canProceed()).as("the consumer declares every operation of %s", recipe).isTrue();
                var managed = kestrel.scenarios().run(ExecutionRequest.of(entry).on(target(sidecar)).policy(JUDGED).managed(KafkaActorExecutorProvider.REFERENCE), BOUND);
                assertThat(managed.scenario().outcome()).as("managed %s: %s", recipe, managed.scenario().outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
                var performed = kestrel.scenarios().run(binding, BOUND);
                assertThat(performed.scenario().outcome()).as("bound %s: %s", recipe, performed.scenario().outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
                assertThat(performed.judgedEvidence()).as("a pass rests on independently witnessed evidence: %s", recipe).isPresent();
                assertThat(assertions(performed.scenario().outcome()).stream().map(a -> a.assertion() + "=" + a.passed()).sorted().toList())
                        .as("the same assertions are judged, whoever performed the operations (%s)", recipe)
                        .isEqualTo(assertions(managed.scenario().outcome()).stream().map(a -> a.assertion() + "=" + a.passed()).sorted().toList());
            }
        }
    }

    @Test void theUnknownProducerRecoveryIsPerformedByTheJavaApplicationWithTheVerdictOfTheManagedExecutor() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).actorExecutor(new KafkaActorExecutorProvider()).build()) {
            var entry = kestrel.catalogue().instantiate(UNKNOWN_PRODUCER, Arguments.of());
            var binding = ExecutionRequest.of(entry).on(target(sidecar)).policy(JUDGED).operations(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE));
            assertThat(kestrel.scenarios().preflight(binding).canProceed()).isTrue();
            var managed = kestrel.scenarios().run(ExecutionRequest.of(entry).on(target(sidecar)).policy(JUDGED).managed(KafkaActorExecutorProvider.REFERENCE), BOUND);
            assertThat(managed.scenario().outcome()).as("managed: %s", managed.scenario().outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
            var performed = kestrel.scenarios().run(binding, BOUND);
            assertThat(performed.scenario().outcome()).as("bound: %s", performed.scenario().outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
            assertThat(assertions(performed.scenario().outcome()).stream().map(a -> a.assertion() + "=" + a.passed()).sorted().toList())
                    .isEqualTo(assertions(managed.scenario().outcome()).stream().map(a -> a.assertion() + "=" + a.passed()).sorted().toList());
            assertThat(bound(kestrel, sidecar, UNKNOWN_PRODUCER, new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE)))).isInstanceOf(ScenarioOutcome.Invalid.class);
        }
    }

    @Test void aConsumerThatDoesNotReportWhatItDidIsInvalidNeverAPassWhateverTheBrokerShows() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            for (var recipe : RECIPES) {
                var outcome = bound(kestrel, sidecar, recipe, new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE)));
                assertThat(outcome).as("%s: %s", recipe, outcome).isInstanceOf(ScenarioOutcome.Invalid.class);
            }
        }
    }

    @Test void aConsumerThatSkipsItsPollOrReportsWhatItDidNotSeeIsFailedOnTheAnswerTheDefinitionStatesNeverAPass() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            // lazy: it does not poll and reports the empty poll it made; the records the recipe states were never delivered to it
            var lazy = bound(kestrel, sidecar, RETENTION, new ConsumerClientBinding(ConsumerClientBinding.Defect.SKIPS_THE_POLL));
            assertThat(lazy).as("a poll that never ran: %s", lazy).isInstanceOf(ScenarioOutcome.Failed.class);
            // dishonest: every offset it reports (the records it polled, the offsets the broker gave) is one past what it received
            var shifted = bound(kestrel, sidecar, RETENTION, new ConsumerClientBinding(ConsumerClientBinding.Defect.REPORTS_SHIFTED_OFFSETS));
            assertThat(shifted).as("offsets that are not the ones received: %s", shifted).isInstanceOf(ScenarioOutcome.Failed.class);
        }
    }

    @Test void aConsumerThatSaysEveryExactProduceWasAcceptedIsFailedOnTheCodeTheBrokerAnsweredNeverAPass() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            for (var recipe : List.of(SHORTFALL, DUPLICATE)) {
                var outcome = bound(kestrel, sidecar, recipe, new ConsumerClientBinding(ConsumerClientBinding.Defect.ACCEPTS_EVERY_PRODUCE));
                assertThat(outcome).as("a response that is not the one the broker gave, %s: %s", recipe, outcome).isInstanceOf(ScenarioOutcome.Failed.class);
            }
        }
    }

    @Test void aConsumerThatSaysEveryExactPartitionReadSucceededIsFailedOnTheCodeTheBrokerAnsweredNeverAPass() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            for (var recipe : List.of(FENCED_EPOCH, FUTURE_EPOCH)) {
                var outcome = bound(kestrel, sidecar, recipe, new ConsumerClientBinding(ConsumerClientBinding.Defect.ACCEPTS_EVERY_READ));
                assertThat(outcome).as("a Fetch or ListOffsets answer that is not the one the broker gave, %s: %s", recipe, outcome).isInstanceOf(ScenarioOutcome.Failed.class);
            }
        }
    }

    @Test void anAdministrationClientThatSaysEveryRequestSucceededOrThatSendsNothingIsFailedOnTheBrokersOwnEvidenceNeverAPass() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            // a wrong answer: the topic that is missing is reported deleted
            var wrong = bound(kestrel, sidecar, DELETE_TOPICS, new ConsumerClientBinding(ConsumerClientBinding.Defect.ACCEPTS_EVERY_ADMIN_REQUEST));
            assertThat(wrong).as("a verdict that is not the one the broker gave: %s", wrong).isInstanceOf(ScenarioOutcome.Failed.class);
            // nothing sent: the verdicts it reports are the right ones for a request that never reached the broker, and the broker's own request count and topic layout say so
            for (var recipe : List.of(DELETE_TOPICS, EXPAND_TOPIC)) {
                var outcome = bound(kestrel, sidecar, recipe, new ConsumerClientBinding(ConsumerClientBinding.Defect.SKIPS_THE_ADMIN_REQUEST));
                assertThat(outcome).as("a request that was never sent, %s: %s", recipe, outcome).isInstanceOf(ScenarioOutcome.Failed.class);
            }
        }
    }

    @Test void aGroupMemberThatClaimsPartitionsItDoesNotHoldOrHidesTheRevocationsItWasGivenIsFailedNeverAPass() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            for (var recipe : List.of(COOPERATIVE_CHURN, MEMBER_LEAVE)) {
                var outcome = bound(kestrel, sidecar, recipe, new ConsumerClientBinding(ConsumerClientBinding.Defect.CLAIMS_EVERY_PARTITION));
                // every member claiming every partition is not an assignment at all (the claims overlap): the run is Invalid, never a pass
                assertThat(outcome).as("an assignment that is not the one the member held, %s: %s", recipe, outcome).isInstanceOfAny(ScenarioOutcome.Failed.class, ScenarioOutcome.Invalid.class);
            }
            var hidden = bound(kestrel, sidecar, COOPERATIVE_CHURN, new ConsumerClientBinding(ConsumerClientBinding.Defect.HIDES_THE_REVOCATIONS));
            assertThat(hidden).as("a revocation the member was given and did not report: %s", hidden).isInstanceOf(ScenarioOutcome.Failed.class);
        }
    }

    @Test void aTransactionalWriterThatSaysEveryExchangeSucceededOrThatSendsNothingIsFailedOnTheBrokersOwnEvidenceNeverAPass() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            // a wrong answer: the refusals the broker gave (a fenced EndTxn, an unknown producer, a wrong epoch) are reported as acceptances
            for (var recipe : List.of(TXN_FENCED_END, TXN_REINIT, TXN_WRONG_EPOCH, TXN_COMPETING)) {
                var outcome = bound(kestrel, sidecar, recipe, new ConsumerClientBinding(ConsumerClientBinding.Defect.ACCEPTS_EVERY_TRANSACTION_REQUEST));
                assertThat(outcome).as("an exchange answered otherwise than the broker answered it, %s: %s", recipe, outcome).isInstanceOf(ScenarioOutcome.Failed.class);
            }
            // nothing sent: the broker saw no transaction at all, and what a read committed consumer receives is nothing
            for (var recipe : TRANSACTION_RECIPES) {
                var outcome = bound(kestrel, sidecar, recipe, new ConsumerClientBinding(ConsumerClientBinding.Defect.SKIPS_THE_TRANSACTION_REQUEST));
                // Failed on the evidence that shows the exchanges did not happen, or Invalid where the experiment's fault was never exercised because nothing was sent: never a pass
                assertThat(outcome).as("exchanges that were never sent, %s: %s", recipe, outcome).isInstanceOfAny(ScenarioOutcome.Failed.class, ScenarioOutcome.Invalid.class);
            }
        }
    }

    /**
     * The recipe itself commits on kfake (the client retries its offset commit at the coordinator that took the group over), so the recovery is never reached there: the same experiment
     * with the fault that moves the coordinator replaced by one that refuses the offset commit (INVALID_PRODUCER_EPOCH) is the one whose original cannot commit and whose recovery
     * reprocesses the input. It is derived by this test and claims nothing for the revision it was derived from; the Go binding is held to the same recorded runs.
     */
    static final int REFUSED_OFFSET_COMMIT = 47;
    static final String REFUSED_COMMIT_DERIVATION = "the offset commit of the original transaction is refused (INVALID_PRODUCER_EPOCH) instead of the coordinator moved";

    @Test void aTransactionalGroupClientThatResolvesNothingOrMisreportsWhatItConsumedIsFailedOrInvalidNeverAPass() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var recipe = kestrel.catalogue().instantiate(GROUP_TRANSACTION, Arguments.of());
            var refused = DerivedDefinitions.refusedOffsetCommit(recipe.definition(), REFUSED_OFFSET_COMMIT);
            // a resolution that does not happen: nothing is sent, so the coordinator never sees the offset commit the experiment's fault waits for, and no transaction is ever ended
            for (var definition : List.of(recipe.definition(), refused)) {
                var nothing = kestrel.scenarios().run(ExecutionRequest.of(definition).on(target(sidecar)).policy(JUDGED).operations(new ConsumerClientBinding(ConsumerClientBinding.Defect.RESOLVES_NOTHING)), BOUND).scenario().outcome();
                assertThat(nothing).as("a commit that was never made: %s", nothing).isInstanceOf(ScenarioOutcome.Failed.class);
            }
            java.util.function.Function<ConsumerClientBinding.Defect, ScenarioOutcome> run = defect -> {
                try { return kestrel.scenarios().run(ExecutionRequest.of(refused).on(target(sidecar)).policy(JUDGED).operations(new ConsumerClientBinding(defect)), BOUND).scenario().outcome(); }
                catch (Exception failed) { throw new IllegalStateException(failed); }
            };
            var honest = run.apply(ConsumerClientBinding.Defect.NONE);
            assertThat(honest).as("the original cannot commit and the fresh session reprocesses the input: %s", honest).isInstanceOf(ScenarioOutcome.Passed.class);
            // the value a recovery consumed is the definition's judgment (ProcessedInputAnswer): another value and an empty one are failed claims, none reported is an omitted observation
            for (var defect : List.of(ConsumerClientBinding.Defect.REPORTS_A_WRONG_CONSUMED_VALUE, ConsumerClientBinding.Defect.REPORTS_AN_EMPTY_CONSUMED_VALUE))
                assertThat(run.apply(defect)).as("%s", defect).isInstanceOf(ScenarioOutcome.Failed.class);
            assertThat(run.apply(ConsumerClientBinding.Defect.OMITS_THE_CONSUMED_VALUE)).as("a recovery that reports no value where one is due").isInstanceOf(ScenarioOutcome.Invalid.class);
        }
    }

    /**
     * The recipes the Java consumer cannot perform faithfully, and the blocker each is refused with at preflight (never run): a deliberate and tested property of the binding, not
     * a gap in the admission of receipts. The Java client has no ungrouped topic subscription and no setting for a minimum interval between metadata refreshes; its Admin client cannot decode
     * what kfake answers a creation with; the application performs no exact administration exchange with the controller (a plan that addresses the controller directly is refused by the engine's negotiation of the controller endpoint, which this application does not declare).
     */
    private static final Map<String, String> REFUSED = Map.ofEntries(
            Map.entry("consumer.subscription-all-partitions", "ungrouped subscription"),
            Map.entry("produce.replica-shortfall-before-apply", "minimum metadata refresh age"),
            Map.entry("admin.multi-resource-create-topics", "NullPointerException decoding it"),
            Map.entry("admin.not-controller-recovery", "NullPointerException decoding it"),
            Map.entry("admin.validate-only", "the exact CONTROLLER route"),
            Map.entry("metadata.controller-advertisement-follow", "NullPointerException decoding it"),
            Map.entry("client.throttle-response-and-recovery", "per-request throttle observation"),
            Map.entry("client.java4-broker-roll", "apache-kafka-java:4.1.2"),
            Map.entry("client.java37-broker-roll", "apache-kafka-java:3.7.0"),
            Map.entry("client.librdkafka-broker-roll", "librdkafka-kcat:1.7.1"),
            Map.entry("client.sarama-broker-roll", "sarama:3.6-profile"),
            // the recipes this application does not perform, refused with the operation it lacks (the exact reason is the operation's: nothing here is worked around)
            Map.entry("authorization.scoped-topic-batch", "limited-principal"),
            Map.entry("fetch.triggered-leader-move", "ungrouped subscription"));

    @Test void aRecipeThatTheJavaClientCannotPerformFaithfullyIsRefusedAtPreflightWithTheBlockerNamed() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            for (var id : REFUSED.keySet()) {
                var listed = Catalogue.list().stream().filter(e -> e.id().equals(id)).reduce((first, second) -> second).orElseThrow();
                var entry = kestrel.catalogue().instantiate(new Catalogue.Reference(listed.id(), listed.revision()), Arguments.of());
                // a plan that declares intervention checkpoints needs an explicit choice of a product action at each: the application declares one of its own (the identity pointer of an
                // incarnation recipe) and none that serves the plan, so the choice that the plan's recipe needs is one the application does not declare
                var checkpoints = entry.definition().actorPlan().map(studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload::interventionCheckpoints).orElse(List.of());
                var needed = checkpoints.stream().map(c -> new studio.goodlabs.kafka.kestrel.domain.scenario.ActorBinding.Intervention(c, studio.goodlabs.kafka.kestrel.domain.scenario.ActorBinding.Mode.EXTERNAL,
                        "the-product-action-the-recipe-needs")).toArray(studio.goodlabs.kafka.kestrel.domain.scenario.ActorBinding.Intervention[]::new);
                var refusal = kestrel.scenarios().preflight(ExecutionRequest.of(entry).on(target(sidecar)).policy(JUDGED).operations(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE), needed)).refusalOutcome();
                assertThat(refusal).as("%s is refused before anything is provisioned", id).isPresent();
                assertThat(refusal.get()).isInstanceOf(ScenarioOutcome.Unsupported.class);
                var unsupported = (ScenarioOutcome.Unsupported) refusal.get();
                assertThat(unsupported.stage()).isEqualTo(studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage.PREFLIGHT);
                assertThat(unsupported.detail()).as("the blocker is named: %s", id).contains(REFUSED.get(id));
            }
        }
    }

    @Test void anObservedOnlyDeclarationStillRequiresTheReceiptsOfThePollsAndRefusesARunThatRemovedThem() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            for (var recipe : RECIPES) {
                var derived = DerivedDefinitions.observedOnly(kestrel.catalogue().instantiate(recipe, Arguments.of()).definition());
                var honest = kestrel.scenarios().run(ExecutionRequest.of(derived).on(target(sidecar)).policy(JUDGED).operations(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE)), BOUND).scenario().outcome();
                assertThat(honest).as("observed only, every receipt reported, %s: %s", recipe, honest).isInstanceOf(ScenarioOutcome.Passed.class);
                var removed = kestrel.scenarios().run(ExecutionRequest.of(derived).on(target(sidecar)).policy(JUDGED).operations(new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE))), BOUND).scenario().outcome();
                assertThat(removed).as("observed only, every receipt removed, %s: %s", recipe, removed).isInstanceOf(ScenarioOutcome.Invalid.class);
            }
        }
    }
}
