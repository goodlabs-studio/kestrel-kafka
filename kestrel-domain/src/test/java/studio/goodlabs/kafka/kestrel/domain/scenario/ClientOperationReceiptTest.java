// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActionReferences;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport.Ack;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import org.junit.jupiter.api.Tag;

/**
 * Operation and evidence algebra F1, slice S13: {@code Produce} and {@code SeedRecord} are no longer ordinal-only. Each reports what the
 * client actually did (the record it sent and the offset it was acknowledged at, or the error it saw) and a plan whose operation has no
 * receipt is refused, so a skipped operation is invalid and not a pass. {@code Metadata} is audited and stays ordinal-only by design.
 */
@Tag("slice:S13")
class ClientOperationReceiptTest {
    private static final ActionId OPEN = ActionId.generated(1), PRODUCE = ActionId.generated(2), SEED = ActionId.generated(3), CLOSE = ActionId.generated(4);
    private static final List<String> ACTORS = List.of("w");

    private static ActorWorkload plan() {
        return new PlanBuilder().operations(List.of(
                new ActorWorkload.Open("w"),
                new ActorWorkload.Produce("w", List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(0), "a", "k"), new ActorWorkload.Record(new ActorWorkload.Fixed(1), "b"))),
                new ActorWorkload.SeedRecord("t", 1, "seed", 5000),
                new ActorWorkload.Close("w"))).build("t",List.of(ActorWorkload.Actor.idempotentProducer("w")));
    }

    private static ClientOperationReport.Produced produced(Ack... acks) { return new ClientOperationReport.Produced(PRODUCE, "w", List.of(acks)); }

    private static ClientOperationReport.Seeded seeded(Ack ack) { return new ClientOperationReport.Seeded(SEED, ack); }

    private static Ack ack(int partition, long offset, String key, String value) { return new Ack("t", partition, offset, key, value, ""); }

    private static final Ack A = ack(0, 0, "k", "a"), B = ack(1, 0, null, "b"), S = ack(1, 1, null, "seed");

    private static void validate(ClientOperationReport.Receipt... receipts) {
        var reports = new ArrayList<WorkloadObservations>();
        if (receipts.length > 0) reports.add(new ClientOperationReport(List.of(receipts)));
        ActorReportContract.validateJava(plan(), new ActorReportContract.Completion(plan().ids(), ACTORS, reports));
    }

    @Test void producedAndSeededRecordsAreAdmittedWithTheirReceipts() {
        assertDoesNotThrow(() -> validate(produced(A, B), seeded(S)));
    }

    @Test void aSkippedOperationIsRefusedNotPassed() {
        assertThrows(IllegalArgumentException.class, () -> validate(), "no receipt at all");
        var noSeed = assertThrows(IllegalArgumentException.class, () -> validate(produced(A, B)));
        assertTrue(noSeed.getMessage().contains("SeedRecord"), noSeed.getMessage());
        var noProduce = assertThrows(IllegalArgumentException.class, () -> validate(seeded(S)));
        assertTrue(noProduce.getMessage().contains("Produce"), noProduce.getMessage());
    }

    @Test void aReceiptThatIsNotForTheRecordsTheActionSentIsRefused() {
        assertThrows(IllegalArgumentException.class, () -> validate(produced(A), seeded(S)), "one acknowledgement for two records");
        assertThrows(IllegalArgumentException.class, () -> validate(produced(B, A), seeded(S)), "the records out of order");
        assertThrows(IllegalArgumentException.class, () -> validate(produced(ack(0, 0, null, "a"), B), seeded(S)), "a null key is not the key that was sent");
        assertThrows(IllegalArgumentException.class, () -> validate(produced(ack(1, 0, "k", "a"), B), seeded(S)), "another partition than the declared one");
        assertThrows(IllegalArgumentException.class, () -> validate(produced(new Ack("other", 0, 0, "k", "a", ""), B), seeded(S)), "another topic");
        assertThrows(IllegalArgumentException.class, () -> validate(produced(A, B), seeded(ack(0, 1, null, "seed"))), "the seed on another partition");
        assertThrows(IllegalArgumentException.class, () -> validate(new ClientOperationReport.Produced(PRODUCE, "other", List.of(A, B)), seeded(S)), "another actor");
        assertThrows(IllegalArgumentException.class, () -> validate(produced(A, B), seeded(S), new ClientOperationReport.Seeded(OPEN, S)), "a receipt of an action that sends nothing");
    }

    @Test void aFailedAcknowledgementIsAnObservationAndNotAnAdmissionFailure() {
        var failed = new Ack("t", 0, -1, "k", "a", "the broker did not answer");
        assertDoesNotThrow(() -> validate(produced(failed, B), seeded(S)));
        assertThrows(IllegalArgumentException.class, () -> new Ack("t", 0, 3, "k", "a", "failed yet acknowledged"));
        assertThrows(IllegalArgumentException.class, () -> new Ack("t", 0, -2, "k", "a", ""), "acknowledged below the unknown offset");
        assertDoesNotThrow(() -> new Ack("t", 0, -1, "k", "a", ""), "a relayed duplicate is acknowledged with Kafka's unknown offset");
    }

    @Test void theReceiptIsAdmittedOneActionAtATimeAndRequiredWhereverTheActionIs() {
        var plan = plan();
        var produce = new ClientOperationReport(List.of(produced(A, B)));
        assertTrue(ActorReportContract.admitsIncrementally(plan.find(new studio.goodlabs.kafka.kestrel.domain.identity.ActionRef(PRODUCE)).orElseThrow()));
        assertTrue(ActorReportContract.admitsIncrementally(plan.find(new studio.goodlabs.kafka.kestrel.domain.identity.ActionRef(SEED)).orElseThrow()));
        assertDoesNotThrow(() -> ActorReportContract.admit(plan, PRODUCE, List.of(produce)));
        assertThrows(IllegalArgumentException.class, () -> ActorReportContract.admit(plan, PRODUCE, List.of()), "a Produce the binding reported nothing for");
        assertThrows(IllegalArgumentException.class, () -> ActorReportContract.admit(plan, SEED, List.of(produce)), "the Produce was reported, the seed was skipped");
        assertDoesNotThrow(() -> ActorReportContract.admit(plan, SEED, List.of(new ClientOperationReport(List.of(produced(A, B), seeded(S))))));
        assertThrows(IllegalArgumentException.class, () -> ActorReportContract.admit(plan, OPEN, List.of(produce)), "a receipt for an action not yet reached");
    }

    @Test void ordinalOnlyNoLongerContainsTheOperationsThatSendRecords() {
        assertFalse(ActorReportContract.ordinalOnlyByDesign(new ActorWorkload.Produce("w", List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(0), "a")))));
        assertFalse(ActorReportContract.ordinalOnlyByDesign(new ActorWorkload.SeedRecord("t", 0, "a", 5000)));
        assertTrue(ActorReportContract.ordinalOnlyByDesign(new ActorWorkload.Metadata("w")), "the audited native refresh");
    }

    /**
     * The audit of every catalogue use of {@code Metadata} (algebra F1, S13): a verdict that read the native refresh's answer (topic, partition,
     * leader, broker set) would need a receipt family; none does, so the action is ordinal-only by design. If an assertion ever refers to a
     * Metadata action this test fails, and the action gains the receipt family instead of this exemption.
     */
    @Test void noCatalogueVerdictReadsTheAnswerOfANativeMetadataRefresh() {
        int uses = 0;
        for (var entry : Catalogue.list()) {
            var plan = entry.actorWorkload();
            if (plan.isEmpty()) continue;
            uses += (int) plan.get().operations().stream().filter(ActorWorkload.Metadata.class::isInstance).count();
            for (var assertion : entry.scenario().assertions()) {
                if (!(assertion instanceof ActionReferences references)) continue;
                for (var ref : references.references())
                    assertFalse(plan.get().find(ref).orElse(null) instanceof ActorWorkload.Metadata,
                            entry.id() + "@" + entry.revision() + ": " + assertion.name() + " reads a native Metadata answer, which reports none");
            }
        }
        assertTrue(uses > 0, "the catalogue does use the native Metadata refresh");
    }
}
