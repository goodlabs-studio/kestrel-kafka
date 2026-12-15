// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.KfakeBackendProvider;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.RunEvent;
import studio.goodlabs.kafka.kestrel.api.RunHandle;
import studio.goodlabs.kafka.kestrel.api.RunPolicy;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ControlLaneReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservationBundle;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.Arguments;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;

/**
 * The equivalence of the two bindings (consolidation design 8.9, workflow W2r): the same experiment bound locally, to a Java {@code
 * OperationBinding}, and remotely, to the Go reference binding over the host, is judged the same: the same definition digest, the same outcome,
 * the same assertions, the same story of the engine's lane and the same receipts once the transport is left out; a defective implementation
 * fails identically in both.
 *
 * <p>The two meet in a fixture both must produce (kestrel-tests/remote-go/contracts/equivalence/*.shape). This side runs each experiment with
 * the Java binding and requires its shape to be the file; the Go side (workflows/equivalence_test.go) runs it with its binding over the remote
 * host and requires the same file. Neither can drift without the other failing.
 */
class RemoteBindingEquivalenceTest {
    private static final Duration BOUND = Duration.ofMinutes(3);
    private static final Path FIXTURES = Path.of("..", "remote-go", "contracts", "equivalence");
    private static final RunPolicy JUDGED = RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);

    /**
     * {@code expectedToFail} names a send the definition states is expected to fail (empty: every send must be acknowledged, as the catalogue states it). The
     * Go side applies the same change to the instantiated definition, so the digest, the verdict and the receipts are the same file.
     */
    record Case(String file, Catalogue.Reference reference, java.util.function.Supplier<studio.goodlabs.kafka.kestrel.api.OperationBinding> binding, String expectedToFail,
            int produceVersion, boolean observedOnly, String derivation) {
        Case(String file, Catalogue.Reference reference, java.util.function.Supplier<studio.goodlabs.kafka.kestrel.api.OperationBinding> binding, String expectedToFail) { this(file, reference, binding, expectedToFail, 0, false, ""); }
        Case(String file, Catalogue.Reference reference, java.util.function.Supplier<studio.goodlabs.kafka.kestrel.api.OperationBinding> binding) { this(file, reference, binding, "", 0, false, ""); }
        Case(String file, Catalogue.Reference reference, java.util.function.Supplier<studio.goodlabs.kafka.kestrel.api.OperationBinding> binding, String expectedToFail, int produceVersion) { this(file, reference, binding, expectedToFail, produceVersion, false, ""); }
        /** The same experiment with every answer it states turned into the statement that the answer is observed only (the receipts are still required). */
        static Case observedOnly(String file, Catalogue.Reference reference, java.util.function.Supplier<studio.goodlabs.kafka.kestrel.api.OperationBinding> binding) { return new Case(file, reference, binding, "", 0, true, ""); }
    }

    private static java.util.function.Supplier<studio.goodlabs.kafka.kestrel.api.OperationBinding> publisher(boolean resilient) { return () -> new OrderPublisherBinding(resilient); }

    /** The negative control of the time the engine measures: a publisher that does not observe the quiet interval it is asked to, yet reports the whole of it. */
    private static java.util.function.Supplier<studio.goodlabs.kafka.kestrel.api.OperationBinding> impatientPublisher() { return () -> new OrderPublisherBinding(true, true); }

    private static final List<Case> CASES = List.of(
            new Case("idempotent-produce", new Catalogue.Reference("produce.before-apply-disconnect-idempotent", "5"), publisher(true)),
            new Case("held-head-pipeline", new Catalogue.Reference("produce.held-head-pipeline", "7"), publisher(true)),
            // Elapsed time is the engine's (S16): the quiet interval of this experiment is measured around the invocation, so the same experiment bound to a publisher
            // that returns at once is Invalid, however much time its own receipt says went by.
            new Case("held-head-pipeline-impatient", new Catalogue.Reference("produce.held-head-pipeline", "7"), impatientPublisher()),
            new Case("unknown-producer-recovery", new Catalogue.Reference("produce.unknown-producer-recovery", "2"), publisher(true)),
            new Case("existing-client-leader-move", new Catalogue.Reference("produce.existing-client-leader-move", "4"), publisher(true)),
            new Case("idempotent-produce-defective", new Catalogue.Reference("produce.before-apply-disconnect-idempotent", "5"), publisher(false)),
            new Case("lost-acknowledgement-retry", new Catalogue.Reference("produce.after-apply-response-loss-retry", "11"), publisher(true)),
            new Case("lost-acknowledgement-retry-defective", new Catalogue.Reference("produce.after-apply-response-loss-retry", "11"), publisher(false)),
            // The same defective publisher against a definition that says the lost acknowledgement of the second send is the point (it expects it to fail): the
            // send is then judged as expected and only the retry identity still fails; against the catalogue's definition both fail (the case above).
            new Case("lost-acknowledgement-retry-defective-failure-expected", new Catalogue.Reference("produce.after-apply-response-loss-retry", "11"), publisher(false), "produce-2"),
            new Case("leader-move-retry", new Catalogue.Reference("produce.leader-move-retry", "5"), publisher(true)),
            // The exact Metadata request, handed to a consumer's own client (S13): the answer it reports is judged against what the engine kept; one it
            // does not report is a request KESTREL cannot tell from a skipped one.
            new Case("metadata-isolation", new Catalogue.Reference(Catalogue.METADATA_ISOLATION, "3"), () -> new MetadataProbeBinding(false)),
            new Case("metadata-isolation-unreported", new Catalogue.Reference(Catalogue.METADATA_ISOLATION, "3"), () -> new MetadataProbeBinding(true)),
            // The remaining successors of the legacy phase recipes (consumer-bound qualification, S7c): the order publisher performs them, honest and, where the recipe
            // judges the retry, defective; and the team's ledger performs the transaction recipe, honest and beginning inside its first write without saying so.
            new Case("acknowledged-durability", new Catalogue.Reference(Catalogue.DURABILITY, "3"), publisher(true)),
            new Case("metadata-produce-fetch-roundtrip", new Catalogue.Reference(Catalogue.ROUNDTRIP, "5"), publisher(true)),
            new Case("request-triggered-leader-move", new Catalogue.Reference(Catalogue.TRIGGERED_LEADER, "3"), publisher(true)),
            new Case("after-apply-timeout-retry", new Catalogue.Reference(Catalogue.APPLIED_TIMEOUT, "5"), publisher(true)),
            new Case("after-apply-timeout-retry-defective", new Catalogue.Reference(Catalogue.APPLIED_TIMEOUT, "5"), publisher(false)),
            // The negative control every successor shares: the publisher performs every operation and reports none of them.
            new Case("acknowledged-durability-unreported", new Catalogue.Reference(Catalogue.DURABILITY, "3"), () -> new UnreportingBinding(new OrderPublisherBinding(true))),
            new Case("metadata-produce-fetch-roundtrip-unreported", new Catalogue.Reference(Catalogue.ROUNDTRIP, "5"), () -> new UnreportingBinding(new OrderPublisherBinding(true))),
            new Case("request-triggered-leader-move-unreported", new Catalogue.Reference(Catalogue.TRIGGERED_LEADER, "3"), () -> new UnreportingBinding(new OrderPublisherBinding(true))),
            new Case("leader-move-retry-unreported", new Catalogue.Reference(Catalogue.LEADER, "5"), () -> new UnreportingBinding(new OrderPublisherBinding(true))),
            new Case("offset-commit-retry-coordinator-move-another-offset", new Catalogue.Reference(Catalogue.OFFSET, "10"), group(GroupClientBinding.Defect.COMMITS_ANOTHER_OFFSET)),
            new Case("transaction-commit-abort",new Catalogue.Reference(Catalogue.TRANSACTION, "8"), () -> new LedgerWriterBinding(LedgerWriterBinding.Defect.NONE)),
            new Case("transaction-commit-abort-begins-lazily", new Catalogue.Reference(Catalogue.TRANSACTION, "8"), () -> new LedgerWriterBinding(LedgerWriterBinding.Defect.BEGINS_LAZILY)),
            // The group recipes, performed by a team's group tooling that speaks to the coordinator itself (consumer-bound qualification, S7c successors): the same tool
            // on the Go reference binding is held to the same fixtures, honest and defective.
            new Case("offset-commit-retry", new Catalogue.Reference(Catalogue.OFFSET, "9"), group(GroupClientBinding.Defect.NONE)),
            new Case("offset-commit-retry-coordinator-move", new Catalogue.Reference(Catalogue.OFFSET, "10"), group(GroupClientBinding.Defect.NONE)),
            new Case("offset-commit-retry-accepts-every-commit", new Catalogue.Reference(Catalogue.OFFSET, "9"), group(GroupClientBinding.Defect.REPORTS_EVERY_COMMIT_AS_ACCEPTED)),
            new Case("coordinator-discovery", new Catalogue.Reference(Catalogue.DISCOVERY, "3"), group(GroupClientBinding.Defect.NONE)),
            new Case("coordinator-discovery-wrong-coordinator", new Catalogue.Reference(Catalogue.DISCOVERY, "3"), group(GroupClientBinding.Defect.NAMES_THE_WRONG_COORDINATOR)),
            new Case("coordinator-discovery-unreported", new Catalogue.Reference(Catalogue.DISCOVERY, "3"), group(GroupClientBinding.Defect.FORGETS_TO_REPORT_EXCHANGES)),
            new Case("partial-offset-commit", new Catalogue.Reference(Catalogue.PARTIAL_COMMIT, "4"), group(GroupClientBinding.Defect.NONE)),
            new Case("partial-offset-commit-another-offset", new Catalogue.Reference(Catalogue.PARTIAL_COMMIT, "4"), group(GroupClientBinding.Defect.COMMITS_ANOTHER_OFFSET)),
            // The read, poll and commit families, performed by a team's consumer application (consumer-bound qualification, S21): a directly assigned consumer that resets by a
            // policy and asks a broker for the offsets of the log, and a member of a consumer group that consumes, commits and leaves.
            new Case("direct-consumer-retention", ConsumerBindingWorkflowTest.RETENTION, consumer(ConsumerClientBinding.Defect.NONE)),
            new Case("direct-consumer-retention-unreported", ConsumerBindingWorkflowTest.RETENTION, () -> new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE))),
            new Case("direct-consumer-retention-skips-the-poll", ConsumerBindingWorkflowTest.RETENTION, consumer(ConsumerClientBinding.Defect.SKIPS_THE_POLL)),
            new Case("direct-consumer-retention-shifted-offsets", ConsumerBindingWorkflowTest.RETENTION, consumer(ConsumerClientBinding.Defect.REPORTS_SHIFTED_OFFSETS)),
            new Case("group-member-lifecycle", ConsumerBindingWorkflowTest.LIFECYCLE, consumer(ConsumerClientBinding.Defect.NONE)),
            new Case("group-member-lifecycle-unreported", ConsumerBindingWorkflowTest.LIFECYCLE, () -> new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE))),
            // The exact Produce request over raw protocol frames on the connection to the leader, beside the application's own publisher and a read of the log.
            new Case("wire-produce-replica-shortfall", ConsumerBindingWorkflowTest.SHORTFALL, consumer(ConsumerClientBinding.Defect.NONE)),
            new Case("wire-produce-replica-shortfall-unreported", ConsumerBindingWorkflowTest.SHORTFALL, () -> new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE))),
            new Case("wire-produce-duplicate-sequence", ConsumerBindingWorkflowTest.DUPLICATE, consumer(ConsumerClientBinding.Defect.NONE)),
            new Case("wire-produce-replica-shortfall-accepts-every-produce", ConsumerBindingWorkflowTest.SHORTFALL, consumer(ConsumerClientBinding.Defect.ACCEPTS_EVERY_PRODUCE)),
            new Case("wire-produce-duplicate-sequence-accepts-every-produce", ConsumerBindingWorkflowTest.DUPLICATE, consumer(ConsumerClientBinding.Defect.ACCEPTS_EVERY_PRODUCE)),
            new Case("wire-produce-duplicate-sequence-unreported", ConsumerBindingWorkflowTest.DUPLICATE, () -> new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE))),
            // The exact name-addressed Fetch and ListOffsets with a stale and a future leader epoch (consumer-bound qualification, S21).
            new Case("partition-read-fenced-epoch", ConsumerBindingWorkflowTest.FENCED_EPOCH, consumer(ConsumerClientBinding.Defect.NONE)),
            new Case("partition-read-fenced-epoch-unreported", ConsumerBindingWorkflowTest.FENCED_EPOCH, () -> new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE))),
            new Case("partition-read-fenced-epoch-accepts-every-read", ConsumerBindingWorkflowTest.FENCED_EPOCH, consumer(ConsumerClientBinding.Defect.ACCEPTS_EVERY_READ)),
            new Case("partition-read-future-epoch", ConsumerBindingWorkflowTest.FUTURE_EPOCH, consumer(ConsumerClientBinding.Defect.NONE)),
            new Case("partition-read-future-epoch-unreported", ConsumerBindingWorkflowTest.FUTURE_EPOCH, () -> new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE))),
            new Case("partition-read-future-epoch-accepts-every-read", ConsumerBindingWorkflowTest.FUTURE_EPOCH, consumer(ConsumerClientBinding.Defect.ACCEPTS_EVERY_READ)),
            // The native administration client: a multi-resource DeleteTopics, a CreatePartitions with an IncrementalAlterConfigs.
            new Case("topic-admin-delete", ConsumerBindingWorkflowTest.DELETE_TOPICS, consumer(ConsumerClientBinding.Defect.NONE)),
            new Case("topic-admin-delete-unreported", ConsumerBindingWorkflowTest.DELETE_TOPICS, () -> new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE))),
            new Case("topic-admin-delete-accepts-every-request", ConsumerBindingWorkflowTest.DELETE_TOPICS, consumer(ConsumerClientBinding.Defect.ACCEPTS_EVERY_ADMIN_REQUEST)),
            new Case("topic-admin-delete-sends-nothing", ConsumerBindingWorkflowTest.DELETE_TOPICS, consumer(ConsumerClientBinding.Defect.SKIPS_THE_ADMIN_REQUEST)),
            new Case("topic-admin-expand", ConsumerBindingWorkflowTest.EXPAND_TOPIC, consumer(ConsumerClientBinding.Defect.NONE)),
            new Case("topic-admin-expand-unreported", ConsumerBindingWorkflowTest.EXPAND_TOPIC, () -> new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE))),
            new Case("topic-admin-expand-sends-nothing", ConsumerBindingWorkflowTest.EXPAND_TOPIC, consumer(ConsumerClientBinding.Defect.SKIPS_THE_ADMIN_REQUEST)),
            // Two members of one consumer group: the cooperative rebalance that revokes one partition of one member, and the explicit leave.
            new Case("group-members-cooperative-churn", ConsumerBindingWorkflowTest.COOPERATIVE_CHURN, consumer(ConsumerClientBinding.Defect.NONE)),
            new Case("group-members-cooperative-churn-unreported", ConsumerBindingWorkflowTest.COOPERATIVE_CHURN, () -> new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE))),
            new Case("group-members-cooperative-churn-claims-every-partition", ConsumerBindingWorkflowTest.COOPERATIVE_CHURN, consumer(ConsumerClientBinding.Defect.CLAIMS_EVERY_PARTITION)),
            new Case("group-members-cooperative-churn-hides-the-revocations", ConsumerBindingWorkflowTest.COOPERATIVE_CHURN, consumer(ConsumerClientBinding.Defect.HIDES_THE_REVOCATIONS)),
            new Case("group-members-explicit-leave", ConsumerBindingWorkflowTest.MEMBER_LEAVE, consumer(ConsumerClientBinding.Defect.NONE)),
            new Case("group-members-explicit-leave-unreported", ConsumerBindingWorkflowTest.MEMBER_LEAVE, () -> new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE))),
            new Case("group-members-explicit-leave-claims-every-partition", ConsumerBindingWorkflowTest.MEMBER_LEAVE, consumer(ConsumerClientBinding.Defect.CLAIMS_EVERY_PARTITION)),
            // A classic transactional writer that speaks the transaction protocol itself (consumer-bound qualification, S21).
            new Case("transaction-wire-continuity", ConsumerBindingWorkflowTest.TXN_CONTINUITY, consumer(ConsumerClientBinding.Defect.NONE)),
            new Case("transaction-wire-continuity-unreported", ConsumerBindingWorkflowTest.TXN_CONTINUITY, () -> new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE))),
            new Case("transaction-wire-repeated-abort", ConsumerBindingWorkflowTest.TXN_REPEATED_ABORT, consumer(ConsumerClientBinding.Defect.NONE)),
            new Case("transaction-wire-repeated-abort-unreported", ConsumerBindingWorkflowTest.TXN_REPEATED_ABORT, () -> new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE))),
            new Case("transaction-wire-competing-sockets", ConsumerBindingWorkflowTest.TXN_COMPETING, consumer(ConsumerClientBinding.Defect.NONE)),
            new Case("transaction-wire-competing-sockets-unreported", ConsumerBindingWorkflowTest.TXN_COMPETING, () -> new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE))),
            new Case("transaction-wire-unknown-producer-reinit", ConsumerBindingWorkflowTest.TXN_REINIT, consumer(ConsumerClientBinding.Defect.NONE)),
            new Case("transaction-wire-unknown-producer-reinit-unreported", ConsumerBindingWorkflowTest.TXN_REINIT, () -> new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE))),
            new Case("transaction-wire-wrong-epoch-recovery", ConsumerBindingWorkflowTest.TXN_WRONG_EPOCH, consumer(ConsumerClientBinding.Defect.NONE)),
            new Case("transaction-wire-wrong-epoch-recovery-unreported", ConsumerBindingWorkflowTest.TXN_WRONG_EPOCH, () -> new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE))),
            new Case("transaction-wire-fenced-end-relay", ConsumerBindingWorkflowTest.TXN_FENCED_END, consumer(ConsumerClientBinding.Defect.NONE)),
            new Case("transaction-wire-fenced-end-relay-unreported", ConsumerBindingWorkflowTest.TXN_FENCED_END, () -> new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE))),
            new Case("transaction-wire-competing-sockets-accepts-every-request", ConsumerBindingWorkflowTest.TXN_COMPETING, consumer(ConsumerClientBinding.Defect.ACCEPTS_EVERY_TRANSACTION_REQUEST)),
            new Case("transaction-wire-unknown-producer-reinit-accepts-every-request", ConsumerBindingWorkflowTest.TXN_REINIT, consumer(ConsumerClientBinding.Defect.ACCEPTS_EVERY_TRANSACTION_REQUEST)),
            new Case("transaction-wire-wrong-epoch-recovery-accepts-every-request", ConsumerBindingWorkflowTest.TXN_WRONG_EPOCH, consumer(ConsumerClientBinding.Defect.ACCEPTS_EVERY_TRANSACTION_REQUEST)),
            new Case("transaction-wire-fenced-end-relay-accepts-every-request", ConsumerBindingWorkflowTest.TXN_FENCED_END, consumer(ConsumerClientBinding.Defect.ACCEPTS_EVERY_TRANSACTION_REQUEST)),
            new Case("transaction-wire-continuity-sends-nothing", ConsumerBindingWorkflowTest.TXN_CONTINUITY, consumer(ConsumerClientBinding.Defect.SKIPS_THE_TRANSACTION_REQUEST)),
            new Case("transaction-wire-unknown-producer-reinit-sends-nothing", ConsumerBindingWorkflowTest.TXN_REINIT, consumer(ConsumerClientBinding.Defect.SKIPS_THE_TRANSACTION_REQUEST)),
            // The exact Produce at version 10 (the one version the catalogue's own recipe for it states, which a Java client cannot perform faithfully for another reason): the
            // same experiment as the shortfall above with the version the only difference, derived by the consumer's own test, never a catalogue revision.
            new Case("wire-produce-v10-replica-shortfall", ConsumerBindingWorkflowTest.SHORTFALL, consumer(ConsumerClientBinding.Defect.NONE), "", 10),
            new Case("wire-produce-v10-replica-shortfall-unreported", ConsumerBindingWorkflowTest.SHORTFALL, () -> new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE)), "", 10),
            new Case("wire-produce-v10-replica-shortfall-accepts-every-produce", ConsumerBindingWorkflowTest.SHORTFALL, consumer(ConsumerClientBinding.Defect.ACCEPTS_EVERY_PRODUCE), "", 10),
            // A transactional group client (S24b): the recipe commits on kfake (the client retries the offset commit at the coordinator that took the group over); the experiment
            // derived with the offset commit refused is the one whose recovery reprocesses the input, which is where the consumed value is judged.
            new Case("group-transaction-coordinator-move", ConsumerBindingWorkflowTest.GROUP_TRANSACTION, consumer(ConsumerClientBinding.Defect.NONE)),
            new Case("group-transaction-coordinator-move-unreported", ConsumerBindingWorkflowTest.GROUP_TRANSACTION, () -> new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE))),
            new Case("group-transaction-coordinator-move-resolves-nothing", ConsumerBindingWorkflowTest.GROUP_TRANSACTION, consumer(ConsumerClientBinding.Defect.RESOLVES_NOTHING)),
            refusedCommit("group-transaction-refused-commit", ConsumerClientBinding.Defect.NONE, false),
            refusedCommit("group-transaction-refused-commit-unreported", ConsumerClientBinding.Defect.NONE, true),
            refusedCommit("group-transaction-refused-commit-resolves-nothing", ConsumerClientBinding.Defect.RESOLVES_NOTHING, false),
            refusedCommit("group-transaction-refused-commit-wrong-consumed", ConsumerClientBinding.Defect.REPORTS_A_WRONG_CONSUMED_VALUE, false),
            refusedCommit("group-transaction-refused-commit-empty-consumed", ConsumerClientBinding.Defect.REPORTS_AN_EMPTY_CONSUMED_VALUE, false),
            refusedCommit("group-transaction-refused-commit-omits-consumed", ConsumerClientBinding.Defect.OMITS_THE_CONSUMED_VALUE, false),
            // The transactional producer client (S24d): a native producer that begins, sends inside the transaction, resolves within budgets, settles and is recovered by a fresh producer.
            new Case("producer-transaction-leader-crash", ConsumerBindingWorkflowTest.LEADER_CRASH, consumer(ConsumerClientBinding.Defect.NONE), "", 0, false, RemoteBindingEquivalenceTest.BRANCH_NEUTRAL),
            new Case("producer-transaction-leader-crash-unreported", ConsumerBindingWorkflowTest.LEADER_CRASH, () -> new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE)), "", 0, false, RemoteBindingEquivalenceTest.BRANCH_NEUTRAL),
            new Case("producer-transaction-leader-crash-reports-a-commit-it-aborted", ConsumerBindingWorkflowTest.LEADER_CRASH, consumer(ConsumerClientBinding.Defect.ABORTS_WHAT_IT_REPORTS_COMMITTED), "", 0, false, RemoteBindingEquivalenceTest.BRANCH_NEUTRAL),
            new Case("producer-transaction-coordinator-restart", ConsumerBindingWorkflowTest.COORDINATOR_RESTART, consumer(ConsumerClientBinding.Defect.NONE), "", 0, false, RemoteBindingEquivalenceTest.BRANCH_NEUTRAL),
            new Case("producer-transaction-coordinator-restart-unreported", ConsumerBindingWorkflowTest.COORDINATOR_RESTART, () -> new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE)), "", 0, false, RemoteBindingEquivalenceTest.BRANCH_NEUTRAL),
            new Case("producer-transaction-coordinator-restart-reports-a-commit-it-aborted", ConsumerBindingWorkflowTest.COORDINATOR_RESTART, consumer(ConsumerClientBinding.Defect.ABORTS_WHAT_IT_REPORTS_COMMITTED), "", 0, false, RemoteBindingEquivalenceTest.BRANCH_NEUTRAL),
            new Case("producer-transaction-coordinator-restart-abort", ConsumerBindingWorkflowTest.COORDINATOR_RESTART_ABORT, consumer(ConsumerClientBinding.Defect.NONE)),
            new Case("producer-transaction-coordinator-restart-abort-unreported", ConsumerBindingWorkflowTest.COORDINATOR_RESTART_ABORT, () -> new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE))),
            new Case("producer-transaction-coordinator-restart-abort-commits-what-it-was-told-to-abort", ConsumerBindingWorkflowTest.COORDINATOR_RESTART_ABORT, consumer(ConsumerClientBinding.Defect.COMMITS_WHAT_IT_WAS_TOLD_TO_ABORT)),
            new Case("producer-transaction-unknown-producer", ConsumerBindingWorkflowTest.UNKNOWN_PRODUCER, consumer(ConsumerClientBinding.Defect.NONE), "", 0, false, RemoteBindingEquivalenceTest.BRANCH_NEUTRAL),
            new Case("producer-transaction-unknown-producer-unreported", ConsumerBindingWorkflowTest.UNKNOWN_PRODUCER, () -> new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE)), "", 0, false, RemoteBindingEquivalenceTest.BRANCH_NEUTRAL),
            // The topic incarnation client (S24c): an exact Metadata, the Fetch addressed by the identity it reported, the native offset lookup and the identity pointer kept at each checkpoint.
            new Case("topic-incarnation", ConsumerBindingWorkflowTest.TOPIC_INCARNATION, consumer(ConsumerClientBinding.Defect.NONE)),
            new Case("topic-incarnation-unreported", ConsumerBindingWorkflowTest.TOPIC_INCARNATION, () -> new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE))),
            new Case("topic-incarnation-accepts-every-read", ConsumerBindingWorkflowTest.TOPIC_INCARNATION, consumer(ConsumerClientBinding.Defect.ACCEPTS_EVERY_READ)),
            new Case("topic-incarnation-fetches-nothing", ConsumerBindingWorkflowTest.TOPIC_INCARNATION, consumer(ConsumerClientBinding.Defect.FETCHES_NOTHING)),
            new Case("topic-incarnation-reports-the-current-topic-id", ConsumerBindingWorkflowTest.TOPIC_INCARNATION, consumer(ConsumerClientBinding.Defect.REPORTS_THE_CURRENT_TOPIC_ID)),
            // The overlapping initialization client (S24c): an initialization left outstanding while another connection takes the transactional id over, joined after, and probed.
            new Case("overlapping-init", ConsumerBindingWorkflowTest.OVERLAPPING_INIT, consumer(ConsumerClientBinding.Defect.NONE)),
            new Case("overlapping-init-unreported", ConsumerBindingWorkflowTest.OVERLAPPING_INIT, () -> new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE))),
            new Case("overlapping-init-transaction-sends-nothing", ConsumerBindingWorkflowTest.OVERLAPPING_INIT, consumer(ConsumerClientBinding.Defect.SKIPS_THE_TRANSACTION_REQUEST)),
            // The transactional offset client (S24c): a group member that joins and syncs, a transaction that stages an offset for the group, the stable fetch that waits it out.
            new Case("transactional-offset", ConsumerBindingWorkflowTest.TRANSACTIONAL_OFFSET, consumer(ConsumerClientBinding.Defect.NONE)),
            new Case("transactional-offset-unreported", ConsumerBindingWorkflowTest.TRANSACTIONAL_OFFSET, () -> new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE))),
            new Case("transactional-offset-reports-a-pending-offset-as-stable", ConsumerBindingWorkflowTest.TRANSACTIONAL_OFFSET, consumer(ConsumerClientBinding.Defect.REPORTS_A_PENDING_OFFSET_AS_STABLE)),
            new Case("transactional-offset-stages-nothing", ConsumerBindingWorkflowTest.TRANSACTIONAL_OFFSET, consumer(ConsumerClientBinding.Defect.STAGES_NOTHING)),
            // An observed-only statement still requires every receipt (owner review): the honest application passes, the one that removed its receipts is INVALID, on both surfaces.
            Case.observedOnly("group-member-lifecycle-observed-only", ConsumerBindingWorkflowTest.LIFECYCLE, consumer(ConsumerClientBinding.Defect.NONE)),
            Case.observedOnly("group-member-lifecycle-observed-only-unreported", ConsumerBindingWorkflowTest.LIFECYCLE, () -> new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE))),
            Case.observedOnly("direct-consumer-retention-observed-only", ConsumerBindingWorkflowTest.RETENTION, consumer(ConsumerClientBinding.Defect.NONE)),
            Case.observedOnly("direct-consumer-retention-observed-only-unreported", ConsumerBindingWorkflowTest.RETENTION, () -> new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE))));

    /** The explicit choice of a product action at each checkpoint the plan declares as an intervention: only the incarnation recipe declares any, and the application's own pointer is its action. */
    private static studio.goodlabs.kafka.kestrel.domain.scenario.ActorBinding.Intervention[] interventionsOf(Case c) {
        if (!c.reference().equals(ConsumerBindingWorkflowTest.TOPIC_INCARNATION)) return new studio.goodlabs.kafka.kestrel.domain.scenario.ActorBinding.Intervention[0];
        return new studio.goodlabs.kafka.kestrel.domain.scenario.ActorBinding.Intervention[] {
                new studio.goodlabs.kafka.kestrel.domain.scenario.ActorBinding.Intervention("old-pointer", studio.goodlabs.kafka.kestrel.domain.scenario.ActorBinding.Mode.EXTERNAL, ConsumerClientBinding.PERSIST_TOPIC_IDENTITY),
                new studio.goodlabs.kafka.kestrel.domain.scenario.ActorBinding.Intervention("new-pointer", studio.goodlabs.kafka.kestrel.domain.scenario.ActorBinding.Mode.EXTERNAL, ConsumerClientBinding.PERSIST_TOPIC_IDENTITY)};
    }

    private static java.util.function.Supplier<studio.goodlabs.kafka.kestrel.api.OperationBinding> consumer(ConsumerClientBinding.Defect defect) { return () -> new ConsumerClientBinding(defect); }

    /** The transactional group client's experiment derived with the offset commit of the original refused; {@code unreported} removes every receipt the client reports. */
    private static Case refusedCommit(String file, ConsumerClientBinding.Defect defect, boolean unreported) {
        return new Case(file, ConsumerBindingWorkflowTest.GROUP_TRANSACTION, unreported ? () -> new UnreportingBinding(new ConsumerClientBinding(defect)) : consumer(defect), "", 0, false,
                ConsumerBindingWorkflowTest.REFUSED_COMMIT_DERIVATION);
    }

    private static java.util.function.Supplier<studio.goodlabs.kafka.kestrel.api.OperationBinding> group(GroupClientBinding.Defect defect) { return () -> new GroupClientBinding(defect); }

    private static String partitionOffsetValue(int partition, long offset, String value) { return partition + "@" + offset + "=" + value; }

    /** Partitions as the Go side prints them: space separated in brackets. */
    private static String partitionsText(List<Integer> partitions) { return "[" + String.join(" ", partitions.stream().map(String::valueOf).toList()) + "]"; }

    static String shapeOf(Case c, RunHandle<?> run, RunHandle.Result<?> result) {
        var out = new StringBuilder();
        out.append("experiment ").append(c.reference().id()).append(' ').append(c.reference().revision()).append('\n');
        if (c.produceVersion() != 0) out.append("derived every exact Produce at v").append(c.produceVersion()).append('\n');
        if (c.observedOnly()) out.append("derived every answer observed only\n");
        if (!c.derivation().isEmpty()) out.append("derived ").append(c.derivation()).append('\n');
        out.append("digest ").append(run.provenance().definitionDigest().orElseThrow()).append('\n');
        var outcome = result.scenario().outcome();
        List<AssertionResult> assertions = outcome instanceof ScenarioOutcome.Passed p ? p.assertions()
                : outcome instanceof ScenarioOutcome.Failed f ? f.assertions() : List.of();
        out.append("outcome ").append(outcome instanceof ScenarioOutcome.Passed ? "PASSED" : outcome instanceof ScenarioOutcome.Failed ? "FAILED" : outcome.getClass().getSimpleName().toUpperCase()).append('\n');
        assertions.stream().sorted(Comparator.comparing(AssertionResult::assertion)).forEach(a -> out.append("assertion ").append(a.assertion()).append(' ').append(a.passed()).append('\n'));
        for (var event : run.events().after(0)) {
            if (event instanceof RunEvent.CheckpointArrived arrived) out.append("lane arrived:").append(arrived.checkpoint()).append('\n');
            else if (event instanceof RunEvent.CheckpointResumed resumed) out.append("lane resumed:").append(resumed.checkpoint()).append('\n');
            else if (event instanceof RunEvent.InterventionRecorded recorded) out.append("lane intervention:").append(recorded.checkpoint()).append('\n');
        }
        var reports = new ArrayList<WorkloadObservations>();
        var answers = new ArrayList<String>();
        result.report().ifPresent(claimed -> {
            var report = (WorkloadObservations) claimed;
            if (report instanceof WorkloadObservationBundle bundle) reports.addAll(bundle.reports()); else reports.add(report);
        });
        for (var report : reports) {
            if (report instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolExchangeReport exchanges) {
                for (var receipt : exchanges.receipts()) {
                    if (receipt instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolExchangeReport.Admin admin) {
                        answers.add("admin " + admin.action().value() + " route=" + admin.route().name() + " version=" + (admin.version().isPresent() ? admin.version().getAsInt() : 0) + " ["
                                + String.join(", ", admin.verdicts().stream().map(v -> v.topic() + ":" + v.error() + (v.configValue().isPresent() ? "=" + v.configValue().get() : "")).toList()) + "]");
                    }
                    if (receipt instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolExchangeReport.Metadata m) {
                        out.append("metadata ").append(m.action().value()).append(' ').append(m.topic()).append(" error=").append(m.error()).append(" partitions=")
                                .append("[" + String.join(" ", m.partitions().stream().map(p -> p.partition() + ":" + p.error()).sorted().toList()) + "]").append(" brokers=").append(m.brokers().size()).append('\n');
                    }
                }
            }
        }
        // What the probes report: the throttle one exact Produce carried and the ranges one ApiVersions request advertised (operation-family qualification, S21).
        for (var report : reports) {
            if (report instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolExchangeReport exchanges)
                for (var receipt : exchanges.receipts())
                    if (receipt instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolExchangeReport.Throttle t) answers.add("throttle " + t.action().value() + " millis=" + t.millis());
            if (report instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ApiVersionReport versions)
                for (var probe : versions.probes())
                    answers.add("apiversions " + probe.action().value() + " " + probe.ranges().stream().map(r -> r.api() + ":" + r.minimum() + "-" + r.maximum()).toList());
        }
        // The Fetch addressed by topic id and the native offset lookup (S24c), by what is the same on every run: the identity is the cluster's, the extent is the experiment's.
        for (var report : reports) {
            if (report instanceof studio.goodlabs.kafka.kestrel.domain.assertion.TopicIdFetchReport fetches)
                for (var receipt : fetches.receipts())
                    answers.add("topicfetch " + receipt.action().value() + " p" + receipt.partition() + " error=" + receipt.error() + receipt.extent().map(e -> " hwm=" + e.highWatermark() + " records=" + (e.recordBytes() > 0) + " values=" + (c.reference().equals(ConsumerBindingWorkflowTest.TOPIC_INCARNATION) ? String.valueOf(e.values().size()) : e.values().toString())).orElse(""));
            if (report instanceof studio.goodlabs.kafka.kestrel.domain.assertion.NativeConsumerReport lookups)
                for (var receipt : lookups.receipts())
                    if (receipt instanceof studio.goodlabs.kafka.kestrel.domain.assertion.NativeConsumerReport.ListOffset listed) answers.add("listed " + listed.action().value() + " p" + listed.partition() + "=" + listed.offset());
        }
        // The initializations joined and the probes of the identity an older one was issued (S24c): the identity is the cluster's, the answer is the experiment's.
        for (var report : reports) {
            if (report instanceof studio.goodlabs.kafka.kestrel.domain.assertion.OverlappingInitReport overlapping) {
                for (var init : overlapping.inits()) answers.add("init " + init.action().value() + " " + init.actor() + " start=" + init.start().value() + " error=" + init.error() + " issued=" + init.producerId().isPresent());
                for (var probe : overlapping.probes()) answers.add("superseded " + probe.action().value() + " " + probe.actor() + " codes=" + probe.codes());
            }
        }
        // The staged transactional offset and the stable offset fetches (S24c): the producer identity is the cluster's, the answers are the experiment's.
        for (var report : reports) {
            if (report instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ProducerOutcomeReport outcomes)
                for (var receipt : outcomes.receipts()) {
                    if (receipt instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ProducerOutcomeReport.StagedOffset staged)
                        answers.add("staged " + staged.action().value() + " " + staged.actor() + " group=" + staged.groupActor() + " add=" + staged.addOffsetsError() + " commit=" + staged.txnOffsetCommitError());
                    if (receipt instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ProducerOutcomeReport.StableOffset stable)
                        answers.add("stable " + stable.action().value() + " top=" + stable.topError() + " partition=" + stable.partitionError() + " offset=" + (stable.offset().isPresent() ? stable.offset().getAsLong() : "none"));
                }
        }
        // The legs of a paired protocol probe, by the fields that are the same on every run (a producer id, a digest, a topic id and an endpoint are the cluster's, not the experiment's).
        for (var report : reports) {
            if (report instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolProbeReport probes)
                for (var receipt : probes.receipts())
                    for (var leg : List.of(receipt.plain(), receipt.tagged()))
                        answers.add("probe " + receipt.action().value() + " " + leg.topic() + " api=" + leg.api() + " v" + leg.version() + " tag=" + leg.tag().map(t -> String.valueOf(t.id())).orElse("none")
                                + " commit=" + leg.commitCodes() + " enrol=" + leg.enrolCodes() + " response=" + leg.responseCodes());
        }
        // The exact-wire group answers, the coordinator lookups and the multi-partition offset answers the client reports (sorted: the order of the families is not part of the shape).
        for (var report : reports) {
            if (report instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport wires) {
                for (var response : wires.responses())
                    answers.add("wire " + response.action().value() + " " + response.kind().name() + " errors=" + response.errors() + " offset=" + (response.offset().isPresent() ? response.offset().getAsLong() : "none"));
            } else if (report instanceof studio.goodlabs.kafka.kestrel.domain.assertion.CoordinatorDiscoveryReport discovery) {
                for (var lookup : discovery.lookups())
                    answers.add("lookup " + lookup.action().value() + " " + lookup.kind().name() + " v" + lookup.version() + " attempts=" + lookup.attempts() + " preceding=" + lookup.precedingErrors()
                            + " keys=" + lookup.keys().stream().map(k -> k.key() + ":" + k.error() + "@" + k.node()).toList());
            } else if (report instanceof studio.goodlabs.kafka.kestrel.domain.assertion.PartitionedOffsetReport partitioned) {
                for (var receipt : partitioned.receipts())
                    answers.add("offsets " + receipt.action().value() + " " + receipt.results().stream().map(r -> r.partition() + ":" + r.error() + "@" + (r.absent() ? "absent" : r.offset())).toList());
            }
        }
        answers.stream().sorted().forEach(line -> out.append(line).append('\n'));
        for (var report : reports) {
            if (report instanceof ActorReadReport reads) {
                for (var read : reads.reads()) {
                    // a read across partitions promises no order between them
                    var records = read.records().stream().map(r -> partitionOffsetValue(r.partition(), r.offset(), r.value())).sorted().toList();
                    out.append("read ").append(read.action().value()).append(' ').append(read.kind().name()).append(' ').append(read.isolation().name())
                            .append(" [").append(String.join(" ", records)).append("]\n");
                }
            }
        }
        for (var report : reports) {
            if (report instanceof ClientOperationReport operations) {
                for (var receipt : operations.receipts()) {
                    if (receipt instanceof ClientOperationReport.Began began) { out.append("began ").append(began.action().value()).append(" completed=").append(began.completed()).append('\n'); continue; }
                    if (receipt instanceof ClientOperationReport.Ended ended) {
                        out.append("ended ").append(ended.action().value()).append(" commit=").append(ended.commit()).append(" completed=").append(ended.completed()).append('\n');
                        continue;
                    }
                    var acks = receipt instanceof ClientOperationReport.Produced produced ? produced.acks() : List.of(((ClientOperationReport.Seeded) receipt).ack());
                    out.append("sent ").append(receipt.action().value()).append(" [")
                            .append(String.join(" ", acks.stream().map(a -> a.acknowledged() ? partitionOffsetValue(a.partition(), a.offset(), a.value()) : a.partition() + "@failed=" + a.value()).toList()))
                            .append("]\n");
                }
            }
        }
        for (var report : reports) {
            if (report instanceof ControlLaneReport control) {
                for (var receipt : control.receipts()) {
                    if (receipt instanceof ControlLaneReport.Quiet quiet) {
                        out.append("quiet ").append(quiet.action().value()).append(" completions=").append(quiet.completions()).append('\n');
                    } else if (receipt instanceof ControlLaneReport.Values values) {
                        // a member of a group that consumes two partitions is promised no order between them
                        out.append("values ").append(values.action().value()).append(" [").append(String.join(" ", values.values().stream().sorted().toList())).append("] errors=").append(values.errors().size()).append('\n');
                    } else if (receipt instanceof ControlLaneReport.Assignment assignment) {
                        out.append("assignment ").append(assignment.action().value()).append(" [").append(String.join(" ", assignment.members().stream().map(m -> m.actor() + "=" + partitionsText(m.partitions())).toList())).append("]\n");
                    } else if (receipt instanceof ControlLaneReport.PartitionBinding binding) {
                        out.append("bound ").append(binding.action().value()).append(' ').append(binding.actor()).append(" as ").append(binding.name()).append(" owning ").append(partitionsText(binding.owned())).append('\n');
                    } else if (receipt instanceof ControlLaneReport.Revocations revocations) {
                        out.append("revocations ").append(revocations.action().value()).append(' ').append(revocations.actor()).append(" [").append(String.join(" ", revocations.events().stream().map(RemoteBindingEquivalenceTest::partitionsText).toList())).append("]\n");
                    } else if (receipt instanceof ControlLaneReport.Processed processed) {
                        out.append("processed ").append(processed.action().value()).append(' ').append(processed.actor()).append(' ').append(processed.inputTopic()).append(' ')
                                .append(partitionOffsetValue(processed.inputPartition(), processed.inputOffset(), processed.input())).append(" -> ").append(processed.outputTopic()).append(' ')
                                .append(partitionOffsetValue(processed.outputPartition(), processed.outputOffset(), processed.output())).append('\n');
                    }
                }
            }
        }
        // The resolution a transactional group client made and the recovery of it, by what is the same on every run (the text of an error is the client's own).
        for (var report : reports) {
            if (report instanceof studio.goodlabs.kafka.kestrel.domain.assertion.TransactionResolutionReport transactions) {
                for (var resolution : transactions.resolutions())
                    out.append("resolution ").append(resolution.action().value()).append(' ').append(resolution.actor()).append(" produced=").append(resolution.produced()).append(" commitAttempted=").append(resolution.commitAttempted())
                            .append(" committed=").append(resolution.committed()).append(" commitRefused=").append(!resolution.commitError().isEmpty()).append(" abortAttempted=").append(resolution.abortAttempted()).append('\n');
                for (var recovery : transactions.recoveries())
                    out.append("recovery ").append(recovery.action().value()).append(' ').append(recovery.actor()).append(" prior=").append(recovery.prior().value()).append(" skipped=").append(recovery.skipped())
                            .append(" committed=").append(recovery.committed()).append(" consumed=").append(recovery.consumed().map(v -> "'" + v + "'").orElse("none")).append('\n');
            }
        }
        // What the consumer reports it polled and committed, record by record (a read across partitions promises no order between them).
        var consumed = new ArrayList<String>();
        for (var report : reports) {
            if (report instanceof studio.goodlabs.kafka.kestrel.domain.assertion.NativeConsumerReport polls) {
                for (var receipt : polls.receipts()) {
                    if (receipt instanceof studio.goodlabs.kafka.kestrel.domain.assertion.NativeConsumerReport.Poll poll) {
                        consumed.add("poll " + poll.action().value() + " [" + String.join(" ", poll.records().stream().map(r -> c.reference().equals(ConsumerBindingWorkflowTest.TOPIC_INCARNATION) ? r.partition() + "@" + r.offset() : partitionOffsetValue(r.partition(), r.offset(), r.value())).sorted().toList())
                                + "] errors=" + poll.kafkaCodes());
                    } else if (receipt instanceof studio.goodlabs.kafka.kestrel.domain.assertion.NativeConsumerReport.Commit commit) {
                        consumed.add("commit " + commit.action().value());
                    }
                }
            }
        }
        consumed.stream().sorted().forEach(line -> out.append(line).append('\n'));
        if (c.derivation().equals(BRANCH_NEUTRAL))
            return java.util.Arrays.stream(out.toString().split("\n", -1)).filter(l -> !l.startsWith("read ") && !l.startsWith("sent ") && !l.startsWith("resolution ") && !l.startsWith("recovery ")).collect(java.util.stream.Collectors.joining("\n"));
        return out.toString();
    }

    /** An experiment whose passing branch is the client's own: the lines that state which branch was taken are not compared (the Go side states the same text). */
    static final String BRANCH_NEUTRAL = "the branch after the fault is the client's and the timing's own, and the definition passes either (the commit, or the abort and the replacement; after an injected UNKNOWN_PRODUCER_ID the Java client retries the Produce and commits while franz-go reports the error): the acknowledgements, reads, resolution and recovery are not compared, the outcome and the judged assertions are";

    /** The definition with the outcome of one named send changed from acknowledged to failed, everything else as it was. */
    private static studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario expecting(studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario definition, String send) {
        var scenario = definition.scenario();
        var assertions = new ArrayList<studio.goodlabs.kafka.kestrel.domain.assertion.Assertion>();
        for (var a : scenario.assertions()) {
            if (a instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle sends) {
                assertions.add(new studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle(sends.operations().stream().map(e -> e.action().id().value().equals(send)
                        ? new studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle.Expected(e.action(), studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle.Outcome.FAILED) : e).toList()));
            } else assertions.add(a);
        }
        return new studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario(new studio.goodlabs.kafka.kestrel.domain.scenario.Scenario(scenario.name(), scenario.cluster(),
                scenario.requirements(), scenario.steps(), assertions, scenario.deadline(), scenario.compatibility(), scenario.variants(), scenario.premises(), scenario.resolvedFrom()),
                definition.workload());
    }

    @Test void theJavaLocalBindingIsJudgedExactlyAsTheGoRemoteBindingIs() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var target = new ExecutionTarget("kfake", Map.of("address", sidecar.address()));
            // a developer narrows a run to the fixtures whose name contains this text; the full set is what a build runs
            var only = System.getenv("KESTREL_EQUIVALENCE_ONLY");
            for (var c : CASES) {
                if (only != null && !only.isEmpty() && !c.file().contains(only)) continue;
                var entry = kestrel.catalogue().instantiate(c.reference(), Arguments.of());
                boolean refusedCommit = c.derivation().equals(ConsumerBindingWorkflowTest.REFUSED_COMMIT_DERIVATION);
                var definition = c.observedOnly() ? DerivedDefinitions.observedOnly(entry.definition()) : refusedCommit ? DerivedDefinitions.refusedOffsetCommit(entry.definition(), ConsumerBindingWorkflowTest.REFUSED_OFFSET_COMMIT)
                        : c.produceVersion() == 0 ? entry.definition() : DerivedDefinitions.exactProduceAt(entry.definition(), c.produceVersion());
                var request = (c.expectedToFail().isEmpty() && c.produceVersion() == 0 && !c.observedOnly() && !refusedCommit ? ExecutionRequest.of(entry)
                        : ExecutionRequest.of(c.expectedToFail().isEmpty() ? definition : expecting(definition, c.expectedToFail()))).on(target).policy(JUDGED).operations(c.binding().get(), interventionsOf(c));
                try (var run = kestrel.scenarios().start(request)) {
                    var result = run.await(BOUND);
                    var shape = shapeOf(c, run, result);
                    var fixture = FIXTURES.resolve(c.file() + ".shape");
                    assertThat(fixture).as("the fixture both sides must produce: %s", c.file()).exists();
                    assertThat(shape).as("the Java local binding's outcome is the one the Go remote binding's is (%s)", c.file()).isEqualTo(Files.readString(fixture).replace("\r\n", "\n"));
                    assertThat(Optional.of(result.scenario().outcome())).isPresent();
                }
            }
        }
    }
}
