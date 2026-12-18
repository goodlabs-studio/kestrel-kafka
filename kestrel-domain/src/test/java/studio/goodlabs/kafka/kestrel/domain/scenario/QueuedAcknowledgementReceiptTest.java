// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionEvidenceException;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport.Ack;
import studio.goodlabs.kafka.kestrel.domain.assertion.Evidence;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.identity.TopicRef;

/**
 * #525 S23: one acknowledgement receipt. A send that is queued and drained by an {@code AwaitAcks} is reported exactly as a synchronous {@code Produce} is, as a
 * {@code ClientOperationReport.Produced} (keyed by the action that completed it, with the topic, partition, key, value and offset or error of every record), admitted by
 * the one {@code ClientOperationAdmission} and judged by the one {@code ClientOperationOracle} the definition states. {@code QueueProduce} addresses a topic with a
 * {@code TopicRef} as {@code Produce} does. Every refusal below is a receipt the engine must not accept: omitted, partial, extra, mismatched, for another topic, action
 * or actor, or duplicated.
 */
class QueuedAcknowledgementReceiptTest {
    private static final ActionId OPEN = ActionId.generated(1), PRIMARY_QUEUE = ActionId.generated(2), AUDIT_QUEUE = ActionId.generated(3), AWAIT = ActionId.generated(4);
    private static final List<String> ACTORS = List.of("w");
    private static final List<TopicSpec> TOPICS = List.of(new TopicSpec("orders", 2), new TopicSpec("audit", 2));

    private static ActorWorkload.Record record(int partition, String value, String key) { return new ActorWorkload.Record(new ActorWorkload.Fixed(partition), value, key); }

    private static ActorWorkload plan() {
        return new PlanBuilder().operations(List.of(
                new ActorWorkload.Open("w"),
                new ActorWorkload.QueueProduce("w", List.of(record(0, "a", "k"), record(1, "b", null))),
                new ActorWorkload.QueueProduce("w", List.of(record(1, "c", null)), TopicRef.named("audit")),
                new ActorWorkload.AwaitAcks("w", 5000),
                new ActorWorkload.Close("w"))).build("orders",List.of(ActorWorkload.Actor.idempotentProducer("w")));
    }

    private static Ack ack(String topic, int partition, long offset, String key, String value) { return new Ack(topic, partition, offset, key, value, ""); }

    private static final Ack A = ack("orders", 0, 0, "k", "a"), B = ack("orders", 1, 0, null, "b"), C = ack("audit", 1, 0, null, "c");

    private static ClientOperationReport.Produced drained(Ack... acks) { return new ClientOperationReport.Produced(AWAIT, "w", List.of(acks)); }

    private static void validate(ClientOperationReport.Receipt... receipts) {
        var reports = new ArrayList<WorkloadObservations>();
        if (receipts.length > 0) reports.add(new ClientOperationReport(List.of(receipts)));
        ActorReportContract.validateJava(plan(), new ActorReportContract.Completion(plan().ids(), ACTORS, reports));
    }

    @Test void theRecordsOfTheDrainedQueueAreAdmittedWithTheTopicEachWasSentTo() {
        assertDoesNotThrow(() -> validate(drained(A, B, C)));
        assertDoesNotThrow(() -> plan().validateTopics(TOPICS));
        assertEquals("audit", plan().topicOf(((ActorWorkload.QueueProduce) plan().find(ActionRef.generated(3)).orElseThrow()).topic()));
    }

    @Test void aDrainWithNoReceiptIsAnOmissionAndNotAPass() {
        var omitted = assertThrows(IllegalArgumentException.class, () -> validate());
        assertTrue(omitted.getMessage().contains("AwaitAcks"), omitted.getMessage());
    }

    @Test void aPartialReceiptIsRefusedWhateverItOmits() {
        assertThrows(IllegalArgumentException.class, () -> validate(drained(A, B)), "the record queued to the other topic is missing");
        assertThrows(IllegalArgumentException.class, () -> validate(drained(A, C)), "a record of the first queue is missing");
        assertThrows(IllegalArgumentException.class, () -> validate(drained(A, B, C, C)), "an acknowledgement for a record that was never queued");
    }

    @Test void aReceiptForOtherRecordsThanTheQueueHeldIsRefused() {
        assertThrows(IllegalArgumentException.class, () -> validate(drained(B, A, C)), "the records out of the order they were queued in");
        assertThrows(IllegalArgumentException.class, () -> validate(drained(ack("orders", 0, 0, null, "a"), B, C)), "a null key is not the key that was queued");
        assertThrows(IllegalArgumentException.class, () -> validate(drained(ack("orders", 1, 0, "k", "a"), B, C)), "another partition than the queued one");
        assertThrows(IllegalArgumentException.class, () -> validate(drained(A, B, ack("audit", 1, 0, null, "other"))), "another value");
    }

    @Test void aRecordAcknowledgedForTheWrongTopicIsRefused() {
        assertThrows(IllegalArgumentException.class, () -> validate(drained(A, B, ack("orders", 1, 0, null, "c"))), "the audit record reported on the primary topic");
        assertThrows(IllegalArgumentException.class, () -> validate(drained(ack("audit", 0, 0, "k", "a"), B, C)), "the primary record reported on the audit topic");
        assertThrows(IllegalArgumentException.class, () -> validate(drained(A, B, ack("elsewhere", 1, 0, null, "c"))), "a topic the plan never addressed");
    }

    @Test void aReceiptForAnotherActionOrActorIsRefused() {
        assertThrows(IllegalArgumentException.class, () -> validate(new ClientOperationReport.Produced(PRIMARY_QUEUE, "w", List.of(A, B, C))),
                "a queue operation has no receipt of its own: the await that drains it reports it");
        assertThrows(IllegalArgumentException.class, () -> validate(new ClientOperationReport.Produced(OPEN, "w", List.of(A, B, C))), "an action that sends nothing");
        assertThrows(IllegalArgumentException.class, () -> validate(new ClientOperationReport.Produced(AWAIT, "other", List.of(A, B, C))), "another actor");
        assertThrows(IllegalArgumentException.class, () -> validate(new ClientOperationReport.Seeded(AWAIT, A)), "a receipt of another kind");
        assertThrows(IllegalArgumentException.class, () -> validate(drained(A, B, C), new ClientOperationReport.Produced(PRIMARY_QUEUE, "w", List.of(A))), "an extra receipt");
    }

    @Test void aDuplicateReceiptIsRefusedBeforeItCanBeAdmitted() {
        assertThrows(IllegalArgumentException.class, () -> new ClientOperationReport(List.of(drained(A, B, C), drained(A, B, C))));
    }

    @Test void aFailedAcknowledgementIsAnObservationAndNeverAnAdmissionFailure() {
        var refused = new Ack("orders", 0, -1, "k", "a", "org.apache.kafka.common.errors.TimeoutException");
        var skipped = new Ack("audit", 1, -1, null, "c", "org.apache.kafka.common.errors.TimeoutException", false);
        assertDoesNotThrow(() -> validate(drained(refused, B, skipped)));
    }

    @Test void recordsStillQueuedAtTheEndOfAWholePlanWereNeverDrainedButAPrefixIsNotYetJudged() {
        var queued = new java.util.LinkedHashMap<ActionId, ActorWorkload.Action>();
        queued.put(PRIMARY_QUEUE, new ActorWorkload.QueueProduce("w", List.of(record(0, "a", "k"))));
        assertThrows(IllegalArgumentException.class, () -> ClientOperationAdmission.validate("orders", queued, List.of(), List.of()));
        assertDoesNotThrow(() -> ClientOperationAdmission.validate("orders", queued, List.of(), List.of(), false));
    }

    // ---- the judgment: the one statement of the definition ----------------------------------------------------------------------------------------------

    private static List<Assertion> stating(ActionRef action, ClientOperationOracle.Outcome outcome) {
        return List.of(new ClientOperationOracle(List.of(new ClientOperationOracle.Expected(action, outcome))));
    }

    @Test void aDefinitionThatDrainsAQueueMustStateTheOutcomeItRequiresOfIt() {
        var refusal = assertThrows(IllegalArgumentException.class, () -> OperationJudgment.require(plan(), List.of()));
        assertTrue(refusal.getMessage().contains("no judgment"), refusal.getMessage());
        assertDoesNotThrow(() -> OperationJudgment.require(plan(), stating(new ActionRef(AWAIT), ClientOperationOracle.Outcome.ACKNOWLEDGED)));
        assertDoesNotThrow(() -> OperationJudgment.require(plan(), ClientOperationAdmission.oracle(plan()).stream().map(o -> (Assertion) o).toList()));
    }

    @Test void aStatementAboutTheQueueOperationInsteadOfTheAwaitIsRefused() {
        assertThrows(IllegalArgumentException.class, () -> OperationJudgment.require(plan(), stating(new ActionRef(PRIMARY_QUEUE), ClientOperationOracle.Outcome.ACKNOWLEDGED)));
    }

    private static Evidence evidence(ClientOperationReport.Receipt receipt) {
        return new Evidence(List.of(), Map.of(), Optional.of(new ClientOperationReport(List.of(receipt))));
    }

    @Test void oneOracleJudgesASynchronousSendAndADrainedQueueAlike() {
        var ok = new ClientOperationOracle(List.of(new ClientOperationOracle.Expected(new ActionRef(AWAIT), ClientOperationOracle.Outcome.ACKNOWLEDGED)));
        assertTrue(ok.evaluate(evidence(drained(A, B, C))).passed());
        var failed = ok.evaluate(evidence(drained(A, new Ack("orders", 1, -1, null, "b", "boom"), C)));
        assertFalse(failed.passed());
        assertTrue(failed.detail().contains("boom") && failed.detail().contains("record 2"), failed.detail());
        // a refusal required of the drain: every record must have failed
        var refused = new ClientOperationOracle(List.of(new ClientOperationOracle.Expected(new ActionRef(AWAIT), ClientOperationOracle.Outcome.FAILED)));
        assertTrue(refused.evaluate(evidence(drained(new Ack("orders", 0, -1, "k", "a", "x"), new Ack("orders", 1, -1, null, "b", "y"), new Ack("audit", 1, -1, null, "c", "z")))).passed());
        assertFalse(refused.evaluate(evidence(drained(new Ack("orders", 0, -1, "k", "a", "x"), B, new Ack("audit", 1, -1, null, "c", "z")))).passed());
    }

    @Test void aDrainThatWasNeverReportedIsMissingEvidenceNotAPass() {
        var oracle = new ClientOperationOracle(List.of(new ClientOperationOracle.Expected(new ActionRef(AWAIT), ClientOperationOracle.Outcome.ACKNOWLEDGED)));
        assertThrows(AssertionEvidenceException.class, () -> oracle.evaluate(evidence(new ClientOperationReport.Produced(ActionId.generated(9), "w", List.of(A)))));
    }

    // ---- the catalogue --------------------------------------------------------------------------------------------------------------------------------------

    /** The entries whose definitions state the drain's outcome with the one oracle are the ones registered one revision on from the revision that judged it with a bespoke answer. */
    private static final java.util.Set<String> STATED = java.util.Set.of("metadata.concurrent-auto-create", "metadata.create-after-discovery", "produce.acks-all-idempotent-rolls",
            "produce.acks-all-plain-rolls", "produce.crash-after-apply-election", "produce.first-init-loss-unknown-id", "produce.held-head-pipeline", "produce.repeated-leader-flips",
            "produce.stale-leader-answer", "transaction.enrol-response-loss", "transaction.init-response-loss", "transaction.leader-crash-atomicity");

    @Test void exactlyTheEntriesWhosePlansDrainAQueueAreTheOnesRegisteredOneRevisionOn() {
        var draining = new java.util.TreeSet<String>();
        for (var entry : Catalogue.list())
            if (entry.actorWorkload().map(p -> p.operations().stream().anyMatch(a -> a instanceof ActorWorkload.AwaitAcks)).orElse(false)) draining.add(entry.id());
        assertEquals(new java.util.TreeSet<>(STATED), draining);
    }

    @Test void everyAwaitOfTheCatalogueStatesItsAcknowledgementWithTheOneOracleAndNoBespokeAnswer() {
        int checked = 0;
        for (var entry : Catalogue.list()) {
            var plan = entry.actorWorkload();
            if (plan.isEmpty()) continue;
            for (var planned : plan.get().actions()) {
                if (!(planned.action() instanceof ActorWorkload.AwaitAcks)) continue;
                checked++;
                var stated = entry.scenario().assertions().stream().filter(a -> a instanceof ClientOperationOracle).map(a -> (ClientOperationOracle) a)
                        .flatMap(o -> o.operations().stream()).filter(e -> e.action().id().equals(planned.id())).toList();
                assertEquals(1, stated.size(), entry.id() + " " + planned.id());
                assertEquals(ClientOperationOracle.Outcome.ACKNOWLEDGED, stated.get(0).outcome(), entry.id() + " " + planned.id());
            }
        }
        assertTrue(checked > 0);
    }

    // ---- addressing: the topic is a field of the request ------------------------------------------------------------------------------------------------

    private static ActorWorkload queued(TopicRef topic, ActorWorkload.Record... records) {
        return new PlanBuilder().operations(List.of(
                new ActorWorkload.Open("w"), new ActorWorkload.QueueProduce("w", List.of(records), topic), new ActorWorkload.AwaitAcks("w", 5000), new ActorWorkload.Close("w"))).build("orders",List.of(ActorWorkload.Actor.idempotentProducer("w")));
    }

    @Test void aQueueToANamedTopicNeedsThatTopicDeclaredAndItsPartitionsToFit() {
        assertDoesNotThrow(() -> queued(TopicRef.named("audit"), record(1, "x", null)).validateTopics(TOPICS));
        var ghost = assertThrows(IllegalArgumentException.class, () -> queued(TopicRef.named("ghost"), record(0, "x", null)).validateTopics(TOPICS));
        assertTrue(ghost.getMessage().contains("ghost"), ghost.getMessage());
        assertThrows(IllegalArgumentException.class, () -> queued(TopicRef.named("audit"), record(2, "x", null)).validateTopics(TOPICS), "audit has two partitions");
        var primary = assertThrows(IllegalArgumentException.class, () -> queued(TopicRef.named("orders"), record(0, "x", null)).validateTopics(TOPICS));
        assertTrue(primary.getMessage().contains("primary"), primary.getMessage());
        assertTrue(queued(TopicRef.named("audit"), record(0, "x", null)).addressesNamedTopics());
        assertFalse(queued(TopicRef.primary(), record(0, "x", null)).addressesNamedTopics());
    }

    @Test void aBoundPartitionNamesAPartitionOfThePrimaryTopicOnly() {
        var bound = new ActorWorkload.Record(new ActorWorkload.Bound("p"), "x");
        assertThrows(IllegalArgumentException.class, () -> new PlanBuilder().operations(List.of(new ActorWorkload.Open("w"), new ActorWorkload.Open("c"), new ActorWorkload.AwaitAssignment(List.of("c"), 1, 5000), new ActorWorkload.BindPartition("c", "p"),
                        new ActorWorkload.QueueProduce("w", List.of(bound), TopicRef.named("audit")), new ActorWorkload.AwaitAcks("w", 5000), new ActorWorkload.Close("w"), new ActorWorkload.Close("c"))).build("orders",List.of(ActorWorkload.Actor.idempotentProducer("w"), ActorWorkload.Actor.consumer("c", "g", false)))
                .validateTopics(TOPICS));
    }
}
