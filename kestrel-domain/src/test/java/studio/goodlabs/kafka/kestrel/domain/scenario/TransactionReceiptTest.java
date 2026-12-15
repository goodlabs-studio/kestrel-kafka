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
import java.util.Optional;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport.Abandoned;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport.Began;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport.Ended;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport.Identity;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport.Produced;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import org.junit.jupiter.api.Tag;

/**
 * Operation and evidence algebra F1, slice S14: {@code BeginTransaction}, {@code EndTransaction} and {@code AbandonTransaction} are no longer
 * ordinal-only. Each reports the transition the client actually made (its identity, the resolution it performed, the error it saw) and a plan
 * whose transaction operation has no receipt, or whose receipts contradict the order of the plan, is refused: invalid, never a pass.
 */
@Tag("slice:S14")
class TransactionReceiptTest {
    private static final ActionId OPEN = ActionId.generated(1), BEGIN1 = ActionId.generated(2), SEND1 = ActionId.generated(3), COMMIT = ActionId.generated(4),
            BEGIN2 = ActionId.generated(5), SEND2 = ActionId.generated(6), ABANDON = ActionId.generated(7);
    private static final List<String> ACTORS = List.of("w");

    private static ActorWorkload plan() {
        return new PlanBuilder().operations(List.of(
                new ActorWorkload.Open("w"),
                new ActorWorkload.BeginTransaction("w"),
                new ActorWorkload.Produce("w", List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(0), "a"))),
                new ActorWorkload.EndTransaction("w", true, 5000, 0),
                new ActorWorkload.BeginTransaction("w"),
                new ActorWorkload.Produce("w", List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(0), "b"))),
                new ActorWorkload.AbandonTransaction("w", true, 5000))).build("t",List.of(ActorWorkload.Actor.transactionalProducer("w", "tx")));
    }

    private static Optional<Identity> id(long producer, int epoch) { return Optional.of(new Identity(producer, epoch)); }

    private static Began began(ActionId action, int epoch) { return new Began(action, "w", id(7, epoch), ""); }

    private static Ended committed(int epoch) { return new Ended(COMMIT, "w", true, id(7, epoch), ""); }

    private static Abandoned abandoned() { return new Abandoned(ABANDON, "w", true, ""); }

    private static final ClientOperationReport.Ack A = new ClientOperationReport.Ack("t", 0, 0, null, "a", ""),
            B = new ClientOperationReport.Ack("t", 0, 1, null, "b", "");

    private static List<ClientOperationReport.Receipt> all() {
        return List.of(began(BEGIN1, 0), new Produced(SEND1, "w", List.of(A)), committed(0), began(BEGIN2, 0), new Produced(SEND2, "w", List.of(B)), abandoned());
    }

    private static void validate(List<ClientOperationReport.Receipt> receipts) {
        var reports = new ArrayList<WorkloadObservations>();
        if (!receipts.isEmpty()) reports.add(new ClientOperationReport(receipts));
        ActorReportContract.validateJava(plan(), new ActorReportContract.Completion(plan().ids(), ACTORS, reports));
    }

    private static List<ClientOperationReport.Receipt> without(ActionId skipped) { return all().stream().filter(r -> !r.action().equals(skipped)).toList(); }

    @Test void everyTransitionIsAdmittedWithTheReceiptOfWhatTheClientDid() {
        assertDoesNotThrow(() -> validate(all()));
    }

    @Test void aSkippedTransactionOperationIsRefusedNotPassed() {
        for (var skipped : List.of(BEGIN1, COMMIT, BEGIN2, ABANDON)) {
            var refused = assertThrows(IllegalArgumentException.class, () -> validate(without(skipped)), skipped.toString());
            assertTrue(refused.getMessage().contains(skipped.toString()) || refused.getMessage().contains("Transaction"), refused.getMessage());
        }
    }

    @Test void aReceiptThatIsNotForTheOperationItAnswersIsRefused() {
        var wrongActor = new ArrayList<>(all());
        wrongActor.set(0, new Began(BEGIN1, "other", id(7, 0), ""));
        assertThrows(IllegalArgumentException.class, () -> validate(wrongActor), "another actor");
        var aborted = new ArrayList<>(all());
        aborted.set(2, new Ended(COMMIT, "w", false, id(7, 0), ""));
        assertThrows(IllegalArgumentException.class, () -> validate(aborted), "the client reports it aborted where the action committed");
        var wrongKind = new ArrayList<>(all());
        wrongKind.set(2, new Began(COMMIT, "w", id(7, 0), ""));
        assertThrows(IllegalArgumentException.class, () -> validate(wrongKind), "a Begin receipt for an End action");
        var attempt = new ArrayList<>(all());
        attempt.set(5, new Abandoned(ABANDON, "w", false, ""));
        assertThrows(IllegalArgumentException.class, () -> validate(attempt), "no abort attempt reported where one was declared");
    }

    @Test void aTransitionThatContradictsThePlanOrderIsRefused() {
        var reordered = new ArrayList<>(all());
        reordered.set(0, new Began(BEGIN1, "w", Optional.empty(), "the producer was fenced"));
        // the commit cannot have completed on a transaction that never began
        assertThrows(IllegalArgumentException.class, () -> validate(reordered));
        var failedBeginAndEnd = new ArrayList<>(all());
        failedBeginAndEnd.set(0, new Began(BEGIN1, "w", Optional.empty(), "the producer was fenced"));
        failedBeginAndEnd.set(2, new Ended(COMMIT, "w", true, Optional.empty(), "the transaction coordinator was not available"));
        assertDoesNotThrow(() -> validate(failedBeginAndEnd), "a failed begin and a failed end are honest observations");
    }

    @Test void theIdentityOfOneClientNeverChangesAndItsEpochNeverGoesBack() {
        var otherProducer = new ArrayList<>(all());
        otherProducer.set(2, new Ended(COMMIT, "w", true, id(8, 0), ""));
        assertThrows(IllegalArgumentException.class, () -> validate(otherProducer), "another producer id for the same client");
        var older = new ArrayList<>(all());
        older.set(0, began(BEGIN1, 3));
        older.set(2, committed(2));
        assertThrows(IllegalArgumentException.class, () -> validate(older), "the epoch went back");
        var bumped = new ArrayList<>(all());
        bumped.set(2, committed(1));
        bumped.set(3, began(BEGIN2, 1));
        assertDoesNotThrow(() -> validate(bumped), "an epoch that was bumped by the commit");
        var unexposed = new ArrayList<>(all());
        unexposed.set(0, new Began(BEGIN1, "w", Optional.empty(), ""));
        assertDoesNotThrow(() -> validate(unexposed), "a client that exposes no identity reports none");
    }

    @Test void receiptsCannotClaimAnIdentityWhileFailedOrNameNoTransition() {
        assertThrows(IllegalArgumentException.class, () -> new Began(BEGIN1, "w", id(7, 0), "failed yet identified"));
        assertThrows(IllegalArgumentException.class, () -> new Ended(COMMIT, "w", true, id(7, 0), "failed yet identified"));
        assertThrows(IllegalArgumentException.class, () -> new Identity(-1, 0));
        assertThrows(IllegalArgumentException.class, () -> new Identity(1, -1));
        assertThrows(IllegalArgumentException.class, () -> new Abandoned(ABANDON, "w", false, "attempted nothing yet failed"));
    }

    @Test void theReceiptIsAdmittedOneActionAtATimeAndRequiredWhereverTheActionIs() {
        var plan = plan();
        for (var id : List.of(BEGIN1, COMMIT, BEGIN2, ABANDON))
            assertTrue(ActorReportContract.admitsIncrementally(plan.find(new ActionRef(id)).orElseThrow()), id.toString());
        assertDoesNotThrow(() -> ActorReportContract.admit(plan, BEGIN1, List.of(new ClientOperationReport(List.of(began(BEGIN1, 0))))));
        assertThrows(IllegalArgumentException.class, () -> ActorReportContract.admit(plan, BEGIN1, List.of()), "a Begin the binding reported nothing for");
        var upToCommit = new ClientOperationReport(List.of(began(BEGIN1, 0), new Produced(SEND1, "w", List.of(A)), committed(0)));
        assertDoesNotThrow(() -> ActorReportContract.admit(plan, COMMIT, List.of(upToCommit)));
        assertThrows(IllegalArgumentException.class, () -> ActorReportContract.admit(plan, COMMIT,
                List.of(new ClientOperationReport(List.of(new Produced(SEND1, "w", List.of(A)), committed(0))))), "the Begin was skipped");
        assertThrows(IllegalArgumentException.class, () -> ActorReportContract.admit(plan, OPEN, List.of(new ClientOperationReport(List.of(began(OPEN, 0))))), "a receipt for an action that has none");
    }

    @Test void transactionOperationsAreNoLongerOrdinalOnly() {
        assertFalse(ActorReportContract.ordinalOnlyByDesign(new ActorWorkload.BeginTransaction("w")));
        assertTrue(ClientOperationAdmission.supports(new ActorWorkload.BeginTransaction("w")));
        assertTrue(ClientOperationAdmission.supports(new ActorWorkload.EndTransaction("w", true, 5000, 0)));
        assertTrue(ClientOperationAdmission.supports(new ActorWorkload.AbandonTransaction("w", false, 5000)));
        for (var a : List.<ActorWorkload.Action>of(new ActorWorkload.BeginTransaction("w"), new ActorWorkload.EndTransaction("w", true, 5000, 0), new ActorWorkload.AbandonTransaction("w", false, 5000)))
            assertTrue(ActorReportContract.admitsIncrementally(a), "no expectation is embedded, so its receipt is admitted as it is reported");
    }

    @Test void thePlanIsRefusedUnlessExactlyOneAssertionJudgesExactlyItsSendsAndItsTransactionOperations() {
        var plan = plan();
        var derived = ClientOperationAdmission.oracle(plan).orElseThrow();
        assertTrue(derived.references().containsAll(List.of(new ActionRef(BEGIN1), new ActionRef(SEND1), new ActionRef(COMMIT), new ActionRef(BEGIN2), new ActionRef(SEND2), new ActionRef(ABANDON))));
        assertDoesNotThrow(() -> OperationJudgment.require(plan, List.of(derived)));
        var sendsOnly = new ClientOperationOracle(List.of(new ClientOperationOracle.Expected(new ActionRef(SEND1), ClientOperationOracle.Outcome.ACKNOWLEDGED),
                new ClientOperationOracle.Expected(new ActionRef(SEND2), ClientOperationOracle.Outcome.ACKNOWLEDGED)));
        assertThrows(IllegalArgumentException.class, () -> OperationJudgment.require(plan, List.of(sendsOnly)), "the transaction operations are judged by none");
        assertThrows(IllegalArgumentException.class, () -> OperationJudgment.require(plan, List.of()));
        assertThrows(IllegalArgumentException.class, () -> OperationJudgment.require(plan, List.of(derived, derived)));
    }
}
