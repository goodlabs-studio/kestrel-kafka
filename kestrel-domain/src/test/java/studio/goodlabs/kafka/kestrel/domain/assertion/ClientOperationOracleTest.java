// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle.Outcome;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport.Ack;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;

/**
 * Receipt judgment, distinct from receipt admission: a failed acknowledgement is an honest observation that is admitted, and whether it
 * satisfies the experiment is judged here against the outcome the definition states for the operation. A violated expectation is
 * {@code Failed}; a receipt that was never reported is not a pass but missing evidence.
 */
class ClientOperationOracleTest {
    private static final ActionId PRODUCE = ActionId.named("write"), SEED = ActionId.named("seed");
    private static final Ack OK = new Ack("t", 0, 0, null, "a", "");
    private static final Ack ALSO_OK = new Ack("t", 0, -1, null, "b", "");
    private static final Ack LOST = new Ack("t", 0, -1, null, "b", "the broker did not answer");

    private static Evidence evidence(ClientOperationReport.Receipt... receipts) {
        return new Evidence(List.of(), Map.of(), Optional.of(new ClientOperationReport(List.of(receipts))));
    }

    private static ClientOperationReport.Receipt produced(Ack... acks) { return new ClientOperationReport.Produced(PRODUCE, "w", List.of(acks)); }

    private static ClientOperationOracle oracle(Outcome outcome) {
        return new ClientOperationOracle(List.of(new ClientOperationOracle.Expected(new ActionRef(PRODUCE), outcome)));
    }

    @Test void acknowledgedRecordsSatisfyAnExpectedAcknowledgementEvenWithoutAnOffset() {
        assertTrue(oracle(Outcome.ACKNOWLEDGED).evaluate(evidence(produced(OK, ALSO_OK))).passed());
    }

    @Test void aFailedAcknowledgementViolatesAnExpectedAcknowledgementAndNamesTheErrorTheClientSaw() {
        var result = oracle(Outcome.ACKNOWLEDGED).evaluate(evidence(produced(OK, LOST)));
        assertFalse(result.passed());
        assertTrue(result.detail().contains("the broker did not answer") && result.detail().contains("write"), result.detail());
    }

    @Test void aDefinitionThatExpectsTheSendToFailIsSatisfiedByTheFailureAndViolatedByAnAcknowledgement() {
        assertTrue(oracle(Outcome.FAILED).evaluate(evidence(produced(LOST))).passed());
        var acknowledged = oracle(Outcome.FAILED).evaluate(evidence(produced(LOST, OK)));
        assertFalse(acknowledged.passed());
        assertTrue(acknowledged.detail().contains("acknowledged"), acknowledged.detail());
    }

    @Test void aSeedIsJudgedLikeAnyOtherSend() {
        var oracle = new ClientOperationOracle(List.of(new ClientOperationOracle.Expected(new ActionRef(SEED), Outcome.ACKNOWLEDGED)));
        assertTrue(oracle.evaluate(evidence(new ClientOperationReport.Seeded(SEED, OK))).passed());
        assertFalse(oracle.evaluate(evidence(new ClientOperationReport.Seeded(SEED, LOST))).passed());
    }

    @Test void aReceiptThatWasNeverReportedIsMissingEvidenceNotAPassAndNotAFailure() {
        assertThrows(AssertionEvidenceException.class, () -> oracle(Outcome.ACKNOWLEDGED).evaluate(new Evidence(List.of(), Map.of(), Optional.empty())));
        assertThrows(AssertionEvidenceException.class, () -> oracle(Outcome.FAILED).evaluate(evidence(new ClientOperationReport.Seeded(SEED, OK))),
                "a receipt for another action does not answer this one");
    }

    private static final ActionId BEGIN = ActionId.named("begin"), COMMIT = ActionId.named("commit"), ABANDON = ActionId.named("abandon");

    private static ClientOperationOracle transactionOracle(Outcome outcome, ActionId action) {
        return new ClientOperationOracle(List.of(new ClientOperationOracle.Expected(new ActionRef(action), outcome)));
    }

    @Test void aTransactionTransitionIsJudgedFromWhatTheClientReportedLikeASend() {
        var began = new ClientOperationReport.Began(BEGIN, "w", Optional.of(new ClientOperationReport.Identity(7, 0)), "");
        var refused = new ClientOperationReport.Ended(COMMIT, "w", true, Optional.empty(), "the producer was fenced");
        assertTrue(transactionOracle(Outcome.ACKNOWLEDGED, BEGIN).evaluate(evidence(began)).passed());
        var violated = transactionOracle(Outcome.ACKNOWLEDGED, COMMIT).evaluate(evidence(refused));
        assertFalse(violated.passed());
        assertTrue(violated.detail().contains("the producer was fenced") && violated.detail().contains("commit"), violated.detail());
        assertTrue(transactionOracle(Outcome.FAILED, COMMIT).evaluate(evidence(refused)).passed(), "an experiment whose point is a refused commit");
        var completed = new ClientOperationReport.Ended(COMMIT, "w", true, Optional.empty(), "");
        var unexpected = transactionOracle(Outcome.FAILED, COMMIT).evaluate(evidence(completed));
        assertFalse(unexpected.passed());
        assertTrue(unexpected.detail().contains("completed"), unexpected.detail());
    }

    @Test void anAbortThatTheClientAttemptedWhileAbandoningAndSawRefusedDoesNotViolateTheDisposal() {
        var abandoned = new ClientOperationReport.Abandoned(ABANDON, "w", true, "the coordinator was unavailable");
        assertTrue(transactionOracle(Outcome.ACKNOWLEDGED, ABANDON).evaluate(evidence(abandoned)).passed(), "the abort is an attempt; the independent evidence decides");
    }

    @Test void aTransitionThatWasNeverReportedIsMissingEvidenceNotAPassAndNotAFailure() {
        assertThrows(AssertionEvidenceException.class, () -> transactionOracle(Outcome.ACKNOWLEDGED, BEGIN).evaluate(evidence(new ClientOperationReport.Seeded(SEED, OK))));
    }

    @Test void theOracleNamesTheActionsItJudgesAndRefusesToBeEmptyOrAmbiguous() {
        assertEquals(List.of(new ActionRef(PRODUCE)), oracle(Outcome.FAILED).references());
        assertThrows(IllegalArgumentException.class, () -> new ClientOperationOracle(List.of()));
        var twice = new ClientOperationOracle.Expected(new ActionRef(PRODUCE), Outcome.ACKNOWLEDGED);
        assertThrows(IllegalArgumentException.class, () -> new ClientOperationOracle(List.of(twice, twice)), "one expectation per operation");
    }
}
