// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;

/**
 * What the definition requires of the answer to a client operation is judged from the receipt the client reported (#525, S21): a violated answer is a
 * failure (an honest observation of the wrong thing), an absent receipt is missing evidence and never a pass.
 */
class ActionAnswerOracleTest {
    private static final ActionRef A = ActionRef.legacy(1);
    private static final ActionId ID = ActionId.legacy(1);

    private static Evidence with(WorkloadObservations report) { return new Evidence(List.of(), Map.of(), Optional.of(report)); }

    private static boolean passes(ActionAnswerOracle.Answer answer, WorkloadObservations report) {
        return new ActionAnswerOracle(List.of(answer)).evaluate(with(report)).passed();
    }

    @Test void aNativeOffsetLookupMustAnswerTheStatedOffset() {
        var answer = new ActionAnswerOracle.ListOffset(A, 5);
        assertTrue(passes(answer, new NativeConsumerReport(List.of(new NativeConsumerReport.ListOffset("r", ID, 0, 5)), Map.of())));
        assertFalse(passes(answer, new NativeConsumerReport(List.of(new NativeConsumerReport.ListOffset("r", ID, 0, 6)), Map.of())));
    }

    @Test void aMemberRequestMustBeAnsweredWithTheStatedError() {
        var answer = new ActionAnswerOracle.MemberError(A, 25);
        var ok = new OutstandingRequestReport(List.of(new OutstandingRequestReport.Member("a", ID, "m", OptionalInt.empty(), 25, "", OptionalInt.empty())), List.of());
        var wrong = new OutstandingRequestReport(List.of(new OutstandingRequestReport.Member("a", ID, "m", OptionalInt.empty(), 0, "", OptionalInt.empty())), List.of());
        assertTrue(passes(answer, ok));
        assertFalse(passes(answer, wrong));
    }

    @Test void aCommitAttemptIsJudgedByWhatBecameOfIt() {
        var refused = new ProducerOutcomeReport(List.of(new ProducerOutcomeReport.CommitAttempt("w", ID, "fenced", OptionalInt.of(90), true)));
        var succeeded = new ProducerOutcomeReport(List.of(new ProducerOutcomeReport.CommitAttempt("w", ID, "", OptionalInt.empty(), true)));
        assertTrue(passes(new ActionAnswerOracle.CommitAttempt(A, ActionAnswerOracle.CommitResult.REFUSED, OptionalInt.of(90)), refused));
        assertTrue(passes(new ActionAnswerOracle.CommitAttempt(A, ActionAnswerOracle.CommitResult.REFUSED, OptionalInt.empty()), refused));
        assertFalse(passes(new ActionAnswerOracle.CommitAttempt(A, ActionAnswerOracle.CommitResult.REFUSED, OptionalInt.of(120)), refused));
        assertFalse(passes(new ActionAnswerOracle.CommitAttempt(A, ActionAnswerOracle.CommitResult.REFUSED, OptionalInt.empty()), succeeded), "a commit that succeeded where a refusal was required");
        assertTrue(passes(new ActionAnswerOracle.CommitAttempt(A, ActionAnswerOracle.CommitResult.SUCCEEDED, OptionalInt.empty()), succeeded));
        assertFalse(passes(new ActionAnswerOracle.CommitAttempt(A, ActionAnswerOracle.CommitResult.SUCCEEDED, OptionalInt.empty()), refused));
    }

    @Test void aProduceAttemptMustHaveTheStatedOutcome() {
        var acked = new ProducerOutcomeReport(List.of(new ProducerOutcomeReport.Attempt("w", ID, "t", 0, true, "", OptionalInt.empty(), false)));
        var coded = new ProducerOutcomeReport(List.of(new ProducerOutcomeReport.Attempt("w", ID, "t", 0, false, "x", OptionalInt.of(47), false)));
        assertTrue(passes(new ActionAnswerOracle.ProduceAttempt(A, ActionAnswerOracle.AttemptOutcome.SUCCESS, Set.of()), acked));
        assertFalse(passes(new ActionAnswerOracle.ProduceAttempt(A, ActionAnswerOracle.AttemptOutcome.SUCCESS, Set.of()), coded));
        assertTrue(passes(new ActionAnswerOracle.ProduceAttempt(A, ActionAnswerOracle.AttemptOutcome.ERROR_CODES, Set.of(47, 90)), coded));
        assertFalse(passes(new ActionAnswerOracle.ProduceAttempt(A, ActionAnswerOracle.AttemptOutcome.ERROR_CODES, Set.of(90)), coded));
    }

    @Test void aBatchedProduceMustAnswerEachEntityWithOneOfItsStatedErrors() {
        var p = new TopicPartition("t", 0);
        var answer = new ActionAnswerOracle.BatchProduce(A, List.of(new ActionAnswerOracle.EntityErrors(p, Set.of(0, 6))));
        assertTrue(passes(answer, new BatchProduceReport(List.of(new BatchProduceReport.Receipt("w", ID, Map.of(p, 6))))));
        assertFalse(passes(answer, new BatchProduceReport(List.of(new BatchProduceReport.Receipt("w", ID, Map.of(p, 3))))));
    }

    @Test void anAnswerWhoseReceiptWasNeverReportedIsMissingEvidenceNeverAPass() {
        var oracle = new ActionAnswerOracle(List.of(new ActionAnswerOracle.ListOffset(A, 5)));
        var other = new NativeConsumerReport(List.of(new NativeConsumerReport.ListOffset("r", ActionId.legacy(2), 0, 5)), Map.of());
        assertThrows(AssertionEvidenceException.class, () -> oracle.evaluate(with(other)));
        assertThrows(AssertionEvidenceException.class, () -> oracle.evaluate(new Evidence(List.of(), Map.of(), Optional.empty())));
    }

    @Test void aDefinitionStatesOneAnswerPerAction() {
        assertThrows(IllegalArgumentException.class, () -> new ActionAnswerOracle(List.of(new ActionAnswerOracle.ListOffset(A, 1), new ActionAnswerOracle.MemberError(A, 0))));
        assertThrows(IllegalArgumentException.class, () -> new ActionAnswerOracle(List.of()));
    }

    @Test void aConsumerErrorAnswerWithoutACodeRequiresThatNoneWasObserved() {
        var none = new NativeConsumerReport(List.of(new NativeConsumerReport.Errors("m", ID, List.of())), Map.of("m", List.of()));
        var some = new NativeConsumerReport(List.of(new NativeConsumerReport.Errors("m", ID, List.of(new NativeConsumerReport.Error("fenced", OptionalInt.of(82), Optional.of(false))))), Map.of("m", List.of("fenced")));
        var noneRequired = new ActionAnswerOracle.ConsumerErrors(A, OptionalInt.empty(), false);
        assertTrue(passes(noneRequired, none));
        assertFalse(passes(noneRequired, some));
        assertTrue(passes(new ActionAnswerOracle.ConsumerErrors(A, OptionalInt.of(82), true), some));
        assertFalse(passes(new ActionAnswerOracle.ConsumerErrors(A, OptionalInt.of(82), true), none));
    }

    @Test void aThrottleProbeMustCarryTheStatedThrottleWhenOneIsStated() {
        var t = new ProtocolExchangeReport(List.of(new ProtocolExchangeReport.Throttle("w", ID, 10)));
        assertTrue(passes(new ActionAnswerOracle.Throttle(A, OptionalInt.of(10)), t));
        assertFalse(passes(new ActionAnswerOracle.Throttle(A, OptionalInt.of(9)), t));
        assertTrue(passes(new ActionAnswerOracle.Throttle(A, OptionalInt.empty()), t), "observed, not judged");
    }

    @Test void anExactMetadataAnswerIsJudgedByItsErrorPartitionsAndAbsentBrokers() {
        var part = new ProtocolExchangeReport.Partition(0, 0, 1, List.of(1), List.of());
        var seen = new ProtocolExchangeReport(List.of(new ProtocolExchangeReport.Metadata("w", ID, "t", 0, List.of(part), List.of(1), "", OptionalInt.empty())));
        var p0 = new ActionAnswerOracle.MetadataPartition(0, 0, OptionalInt.of(1), List.of(1), List.of());
        assertTrue(passes(new ActionAnswerOracle.Metadata(A, 0, List.of(p0), List.of(2)), seen));
        assertFalse(passes(new ActionAnswerOracle.Metadata(A, 3, List.of(p0), List.of()), seen), "another topic error");
        assertFalse(passes(new ActionAnswerOracle.Metadata(A, 0, List.of(), List.of()), seen), "a partition the definition does not state");
        assertFalse(passes(new ActionAnswerOracle.Metadata(A, 0, List.of(p0), List.of(1)), seen), "a broker that must be absent is listed");
        assertFalse(passes(new ActionAnswerOracle.Metadata(A, 0, List.of(new ActionAnswerOracle.MetadataPartition(0, 0, OptionalInt.of(2), List.of(), List.of())), List.of()), seen), "another leader");
    }

    @Test void anOffsetFetchMustAnswerTheStatedErrorAndOffset() {
        var answer = new ActionAnswerOracle.OffsetFetch(A, 0, 7);
        assertTrue(passes(answer, new OffsetDepartureReport(List.of(new OffsetDepartureReport.Receipt("f", ID, "g", OptionalInt.of(0), OptionalLong.of(7), Optional.empty())))));
        assertFalse(passes(answer, new OffsetDepartureReport(List.of(new OffsetDepartureReport.Receipt("f", ID, "g", OptionalInt.of(0), OptionalLong.of(8), Optional.empty())))));
    }
}
