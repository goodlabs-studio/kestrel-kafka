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
import java.util.function.BiFunction;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;

/**
 * What the definition requires of the answer to a client operation is judged from the receipt the client reported (#525, S21): a violated answer is a
 * failure (an honest observation of the wrong thing), an absent receipt is missing evidence and never a pass.
 */
class ActionAnswerOracleTest {
    private static final ActionRef A = ActionRef.generated(1);
    private static final ActionId ID = ActionId.generated(1);

    private static Evidence with(WorkloadObservations report) { return new Evidence(List.of(), Map.of(), Optional.of(report)); }

    private static boolean passes(ActionAnswerOracle.Answer answer, WorkloadObservations report) {
        return new ActionAnswerOracle(List.of(answer)).evaluate(with(report)).passed();
    }

    @Test void aNativeOffsetLookupMustAnswerTheStatedOffset() {
        var answer = new ActionAnswerOracle.ListOffset(A, 5);
        assertTrue(passes(answer, new NativeConsumerReport(List.of(new NativeConsumerReport.ListOffset("r", ID, 0, 5)))));
        assertFalse(passes(answer, new NativeConsumerReport(List.of(new NativeConsumerReport.ListOffset("r", ID, 0, 6)))));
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

    @Test void everyCallbackOfAnAwaitedSendMustHaveBeenAnAcknowledgment() {
        var answer = new ActionAnswerOracle.AllAcknowledged(A);
        assertTrue(passes(answer, new ControlLaneReport(List.of(new ControlLaneReport.Acknowledged(ID, "w", List.of(new ControlLaneReport.Ack(0, 1, "v", "")))))));
        assertFalse(passes(answer, new ControlLaneReport(List.of(new ControlLaneReport.Acknowledged(ID, "w", List.of(new ControlLaneReport.Ack(0, -1, "v", "TimeoutException")))))), "a failed callback is judged, not admitted as an acknowledgment");
        assertThrows(AssertionEvidenceException.class, () -> passes(answer, new ControlLaneReport(List.of(new ControlLaneReport.Quiet(ActionId.generated(2), "w", 1, 0)))), "a missing receipt is missing evidence");
    }

    @Test void aQuietIntervalMustHaveSeenNoCompletion() {
        var answer = new ActionAnswerOracle.NoCompletion(A);
        assertTrue(passes(answer, new ControlLaneReport(List.of(new ControlLaneReport.Quiet(ID, "w", 100_000_000, 0)))));
        assertFalse(passes(answer, new ControlLaneReport(List.of(new ControlLaneReport.Quiet(ID, "w", 100_000_000, 1)))));
        assertThrows(AssertionEvidenceException.class, () -> passes(answer, new ControlLaneReport(List.of(new ControlLaneReport.Quiet(ActionId.generated(2), "w", 1, 0)))));
    }

    @Test void aStagedOffsetMustHaveBeenAnsweredWithoutError() {
        var answer = new ActionAnswerOracle.OffsetStaged(A);
        assertTrue(passes(answer, new ProducerOutcomeReport(List.of(new ProducerOutcomeReport.StagedOffset("t", ID, "g", 1, 0, 0, 0)))));
        assertFalse(passes(answer, new ProducerOutcomeReport(List.of(new ProducerOutcomeReport.StagedOffset("t", ID, "g", 1, 0, 47, 0)))));
        assertFalse(passes(answer, new ProducerOutcomeReport(List.of(new ProducerOutcomeReport.StagedOffset("t", ID, "g", 1, 0, 0, 25)))));
    }

    @Test void aPipelineQuietStepMustHaveSeenNoResponse() {
        var answer = new ActionAnswerOracle.PipelineQuiet(A);
        assertTrue(passes(answer, new ProtocolExchangeReport(List.of(new ProtocolExchangeReport.Pipeline("w", ID, List.of(), List.of(), Optional.of(true))))));
        assertFalse(passes(answer, new ProtocolExchangeReport(List.of(new ProtocolExchangeReport.Pipeline("w", ID, List.of(), List.of(), Optional.of(false))))));
        assertFalse(passes(answer, new ProtocolExchangeReport(List.of(new ProtocolExchangeReport.Pipeline("w", ID, List.of(), List.of(), Optional.empty())))), "a step that reports no quiet verdict does not pass");
    }

    @Test void aFinalizedFeatureMustBeAtTheStatedLevel() {
        var answer = new ActionAnswerOracle.FeatureLevel(A, 2);
        assertTrue(passes(answer, new ControlLaneReport(List.of(new ControlLaneReport.Feature(ID, "transaction.version", 2)))));
        assertFalse(passes(answer, new ControlLaneReport(List.of(new ControlLaneReport.Feature(ID, "transaction.version", 1)))));
    }

    @Test void aTimedProduceMustTakeTheStatedTimeAndObserveTheStatedThrottle() {
        var answer = new ActionAnswerOracle.TimedProduce(A, 700, OptionalInt.of(2000), OptionalInt.of(1500));
        BiFunction<Long, List<Integer>, ProtocolExchangeReport> report = (nanos, throttles) -> new ProtocolExchangeReport(List.of(new ProtocolExchangeReport.TimedProduce("w", ID, nanos, 0, throttles)));
        assertTrue(passes(answer, report.apply(800_000_000L, List.of(1500))));
        assertFalse(passes(answer, report.apply(600_000_000L, List.of(1500))), "faster than required");
        assertFalse(passes(answer, report.apply(2_000_000_000L, List.of(1500))), "not below the exclusive maximum");
        assertFalse(passes(answer, report.apply(800_000_000L, List.of(1000))), "the stated throttle was not observed");
    }

    @Test void aResolutionThatMustAbortCleanlyFailsOnAnAbortError() {
        BiFunction<Boolean, String, TransactionResolutionReport> report = (aborted, error) -> new TransactionResolutionReport(
                List.of(new TransactionResolutionReport.Resolution("w", ID, false, "", true, false, "TimeoutException", aborted, error)), List.of());
        assertTrue(passes(new ActionAnswerOracle.ResolutionAbort(A, true), report.apply(true, "")));
        assertFalse(passes(new ActionAnswerOracle.ResolutionAbort(A, true), report.apply(true, "ProducerFencedException")));
        assertTrue(passes(new ActionAnswerOracle.ResolutionAbort(A, false), report.apply(true, "ProducerFencedException")), "an observed abort is not judged");
    }

    @Test void keyedRecordsMustHaveReachedTheStatedPartitions() {
        var report = new KeyedBatchReport(List.of(new KeyedBatchReport.Receipt("w", ID, List.of(new KeyedBatchReport.Record(2, 0, "a", "a"), new KeyedBatchReport.Record(3, 0, "b", "b")))));
        assertTrue(passes(new ActionAnswerOracle.KeyedDestinations(A, List.of(2, 3)), report));
        assertTrue(passes(new ActionAnswerOracle.KeyedDestinations(A, List.of()), report));
        assertFalse(passes(new ActionAnswerOracle.KeyedDestinations(A, List.of(1, 2)), report), "partition 1 was never reached");
    }

    @Test void aStableOffsetFetchMustAnswerTheStatedErrorAndOffset() {
        var ok = new ProducerOutcomeReport(List.of(new ProducerOutcomeReport.StableOffset("g", ID, 0, 0, OptionalLong.of(6), 2)));
        var unstable = new ProducerOutcomeReport(List.of(new ProducerOutcomeReport.StableOffset("g", ID, 0, 88, OptionalLong.empty(), 1)));
        assertTrue(passes(new ActionAnswerOracle.StableOffset(A, 0, OptionalLong.of(6)), ok));
        assertFalse(passes(new ActionAnswerOracle.StableOffset(A, 0, OptionalLong.of(7)), ok));
        assertFalse(passes(new ActionAnswerOracle.StableOffset(A, 88, OptionalLong.empty()), ok));
        assertTrue(passes(new ActionAnswerOracle.StableOffset(A, 88, OptionalLong.empty()), unstable));
    }

    @Test void aBatchedProduceMustAnswerEachEntityWithOneOfItsStatedErrors() {
        var p = new TopicPartition("t", 0);
        var answer = new ActionAnswerOracle.BatchProduce(A, List.of(new ActionAnswerOracle.EntityErrors(p, Set.of(0, 6))));
        assertTrue(passes(answer, new BatchProduceReport(List.of(new BatchProduceReport.Receipt("w", ID, Map.of(p, 6))))));
        assertFalse(passes(answer, new BatchProduceReport(List.of(new BatchProduceReport.Receipt("w", ID, Map.of(p, 3))))));
    }

    @Test void anAnswerWhoseReceiptWasNeverReportedIsMissingEvidenceNeverAPass() {
        var oracle = new ActionAnswerOracle(List.of(new ActionAnswerOracle.ListOffset(A, 5)));
        var other = new NativeConsumerReport(List.of(new NativeConsumerReport.ListOffset("r", ActionId.generated(2), 0, 5)));
        assertThrows(AssertionEvidenceException.class, () -> oracle.evaluate(with(other)));
        assertThrows(AssertionEvidenceException.class, () -> oracle.evaluate(new Evidence(List.of(), Map.of(), Optional.empty())));
    }

    @Test void aDefinitionStatesOneAnswerPerAction() {
        assertThrows(IllegalArgumentException.class, () -> new ActionAnswerOracle(List.of(new ActionAnswerOracle.ListOffset(A, 1), new ActionAnswerOracle.MemberError(A, 0))));
        assertThrows(IllegalArgumentException.class, () -> new ActionAnswerOracle(List.of()));
    }

    @Test void aConsumerErrorAnswerWithoutACodeRequiresThatNoneWasObserved() {
        var none = new NativeConsumerReport(List.of(new NativeConsumerReport.Errors("m", ID, List.of())));
        var some = new NativeConsumerReport(List.of(new NativeConsumerReport.Errors("m", ID, List.of(new NativeConsumerReport.Error("fenced", OptionalInt.of(82), Optional.of(false))))));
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

    // ---- the observations that poll or wait (#525, S21, fifth tranche): the request says when to stop, the statement what must have been seen ----------------

    private static NativeConsumerReport polled(List<NativeConsumerReport.Record> records, List<String> errors, List<Integer> codes) {
        return new NativeConsumerReport(List.of(new NativeConsumerReport.Poll("r", ID, records, errors, codes)));
    }

    private static NativeConsumerReport.Record rec(int partition, long offset, String value) { return new NativeConsumerReport.Record(partition, offset, value); }

    private static ActionAnswerOracle.DeliveredRecord at(int partition, long offset, String value) { return new ActionAnswerOracle.DeliveredRecord(partition, offset, value); }

    private static ActionAnswerOracle.Polled polledAnswer(ActionAnswerOracle.Delivery delivery) { return new ActionAnswerOracle.Polled(A, delivery, ActionAnswerOracle.PollErrors.STRICT); }

    @Test void aPollMustHaveReturnedExactlyTheStatedRecordsPerPartitionInOrder() {
        var answer = polledAnswer(new ActionAnswerOracle.Exact(List.of(at(0, 0, "a"), at(0, 1, "b"), at(1, 0, "c"))));
        assertTrue(passes(answer, polled(List.of(rec(0, 0, "a"), rec(1, 0, "c"), rec(0, 1, "b")), List.of(), List.of())), "partitions interleave, each stays in order");
        assertFalse(passes(answer, polled(List.of(rec(0, 1, "b"), rec(0, 0, "a"), rec(1, 0, "c")), List.of(), List.of())), "a partition out of order");
        assertFalse(passes(answer, polled(List.of(rec(0, 0, "a"), rec(0, 1, "b")), List.of(), List.of())), "a record fewer");
        assertFalse(passes(answer, polled(List.of(rec(0, 0, "a"), rec(0, 1, "b"), rec(1, 0, "c"), rec(1, 1, "d")), List.of(), List.of())), "a record more");
        assertFalse(passes(answer, polled(List.of(rec(0, 0, "a"), rec(0, 1, "x"), rec(1, 0, "c")), List.of(), List.of())), "another value");
        assertFalse(passes(answer, polled(List.of(rec(0, 0, "a"), rec(0, 1, "b"), rec(2, 0, "c")), List.of(), List.of())), "another partition");
    }

    @Test void aPrefixPollMayHaveReturnedMoreButMustBeginWithTheStatedRecords() {
        var answer = polledAnswer(new ActionAnswerOracle.Prefix(List.of(at(0, 3, "r3"))));
        assertTrue(passes(answer, polled(List.of(rec(0, 3, "r3"), rec(0, 4, "r4")), List.of(), List.of())));
        assertFalse(passes(answer, polled(List.of(rec(0, 4, "r4")), List.of(), List.of())), "it does not begin with the stated record");
        assertFalse(passes(answer, polled(List.of(rec(0, 3, "r3"), rec(0, 3, "r3")), List.of(), List.of())), "offsets that do not increase");
        assertFalse(passes(answer, polled(List.of(rec(0, 3, "r3"), rec(1, 0, "x")), List.of(), List.of())), "a partition the statement does not name");
    }

    @Test void aPositionsPollStatesOffsetsAndNoValues() {
        var answer = polledAnswer(new ActionAnswerOracle.Positions(List.of(at(0, 0, ""), at(0, 1, ""))));
        assertTrue(passes(answer, polled(List.of(rec(0, 0, "anything"), rec(0, 1, "else")), List.of(), List.of())));
        assertFalse(passes(answer, polled(List.of(rec(0, 0, "x"), rec(0, 2, "y")), List.of(), List.of())), "another position");
        assertThrows(IllegalArgumentException.class, () -> new ActionAnswerOracle.Positions(List.of(at(0, 0, "value"))));
    }

    @Test void anUnorderedPollStatesASetOfValuesAtContiguousOffsets() {
        var answer = polledAnswer(new ActionAnswerOracle.UnorderedValues(List.of(at(0, 0, "b"), at(0, 1, "a"))));
        assertTrue(passes(answer, polled(List.of(rec(0, 0, "a"), rec(0, 1, "b")), List.of(), List.of())), "the values, in either order");
        assertFalse(passes(answer, polled(List.of(rec(0, 0, "a"), rec(0, 1, "c")), List.of(), List.of())), "another value set");
        assertFalse(passes(answer, polled(List.of(rec(0, 0, "a"), rec(0, 2, "b")), List.of(), List.of())), "another position");
    }

    @Test void aPollThatMustEndInOneErrorMustHaveReturnedNoRecordAndOnlyThatError() {
        var answer = polledAnswer(new ActionAnswerOracle.ErrorOnly(6));
        assertTrue(passes(answer, polled(List.of(), List.of("not leader"), List.of(6))));
        assertTrue(passes(answer, polled(List.of(), List.of("not leader", "again"), List.of(6, 6))));
        assertFalse(passes(answer, polled(List.of(), List.of("not leader"), List.of(7))), "another error");
        assertFalse(passes(answer, polled(List.of(rec(0, 0, "a")), List.of("not leader"), List.of(6))), "a record beside the error");
        assertFalse(passes(answer, polled(List.of(), List.of(), List.of())), "no error at all");
    }

    @Test void theErrorsAPollMayHaveRaisedAreThePolicyOfItsStatement() {
        var records = new ActionAnswerOracle.Exact(List.of(at(0, 0, "a")));
        var lossy = polled(List.of(rec(0, 0, "a")), List.of("data loss"), List.of(-2));
        var kafka = polled(List.of(rec(0, 0, "a")), List.of("not leader"), List.of(6));
        assertFalse(passes(new ActionAnswerOracle.Polled(A, records, ActionAnswerOracle.PollErrors.STRICT), lossy));
        assertTrue(passes(new ActionAnswerOracle.Polled(A, records, ActionAnswerOracle.PollErrors.DATA_LOSS_ONLY), lossy));
        assertFalse(passes(new ActionAnswerOracle.Polled(A, records, ActionAnswerOracle.PollErrors.DATA_LOSS_ONLY), kafka), "a Kafka failure is never a data-loss notice");
        assertTrue(passes(new ActionAnswerOracle.Polled(A, records, ActionAnswerOracle.PollErrors.ANY), kafka));
        assertFalse(passes(new ActionAnswerOracle.Polled(A, records, ActionAnswerOracle.PollErrors.ANY), polled(List.of(rec(0, 0, "a")), List.of("x"), List.of(-99))), "a code that is no Kafka error");
        assertFalse(passes(new ActionAnswerOracle.Polled(A, records, ActionAnswerOracle.PollErrors.DATA_LOSS_ONLY), polled(List.of(rec(0, 0, "a")), List.of("data loss"), List.of())), "an error without its code");
    }

    @Test void aNativePollIsJudgedByItsStatementOfWhatItReturned() {
        var one = polled(List.of(rec(0, 0, "a")), List.of(), List.of());
        var none = polled(List.of(), List.of(), List.of());
        assertTrue(passes(polledAnswer(new ActionAnswerOracle.NonEmpty()), one));
        assertFalse(passes(polledAnswer(new ActionAnswerOracle.NonEmpty()), none));
        assertTrue(passes(polledAnswer(new ActionAnswerOracle.Empty()), none));
        assertFalse(passes(polledAnswer(new ActionAnswerOracle.Empty()), one));
        assertTrue(passes(polledAnswer(new ActionAnswerOracle.Contains("a")), one));
        assertFalse(passes(polledAnswer(new ActionAnswerOracle.Contains("z")), one));
        assertTrue(passes(polledAnswer(new ActionAnswerOracle.Unrestricted()), none), "a single call that claims no delivery result");
    }

    @Test void aSubscriptionPollMustHaveReturnedExactlyTheStatedRecordsPerTopicPartition() {
        var answer = new ActionAnswerOracle.TopicDelivery(A, List.of(new ActionAnswerOracle.TopicDelivered("x", 0, 0, "a"), new ActionAnswerOracle.TopicDelivered("y", 0, 0, "b")), false);
        var x = new NativeConsumerReport.TopicRecord("x", 0, 0, "a");
        var y = new NativeConsumerReport.TopicRecord("y", 0, 0, "b");
        java.util.function.BiFunction<List<NativeConsumerReport.TopicRecord>, List<String>, NativeConsumerReport> poll = (records, errors) ->
                new NativeConsumerReport(List.of(new NativeConsumerReport.TopicPoll("r", ID, records, errors)));
        assertTrue(passes(answer, poll.apply(List.of(y, x), List.of())), "topics interleave");
        assertFalse(passes(answer, poll.apply(List.of(x, x), List.of())), "the same record twice");
        assertFalse(passes(answer, poll.apply(List.of(x), List.of())), "a record fewer");
        assertFalse(passes(answer, poll.apply(List.of(x, y), List.of("late"))), "an error that was not permitted");
        assertTrue(passes(new ActionAnswerOracle.TopicDelivery(A, answer.records(), true), poll.apply(List.of(x, y), List.of("late"))));
    }

    @Test void aMemberMustHaveConsumedTheStatedValuesExactlyOrAtLeast() {
        var seen = new ControlLaneReport(List.of(new ControlLaneReport.Values(ID, "m", List.of("a", "b", "c"), List.of())));
        var erred = new ControlLaneReport(List.of(new ControlLaneReport.Values(ID, "m", List.of("a", "b", "c"), List.of("fenced"))));
        assertTrue(passes(new ActionAnswerOracle.ValuesReceived(A, List.of("a", "b", "c"), true), seen));
        assertFalse(passes(new ActionAnswerOracle.ValuesReceived(A, List.of("a", "b"), true), seen), "an extra value where exactly these were required");
        assertFalse(passes(new ActionAnswerOracle.ValuesReceived(A, List.of("c", "b", "a"), true), seen), "another order");
        assertFalse(passes(new ActionAnswerOracle.ValuesReceived(A, List.of("a", "b", "c"), true), erred), "an error where none was permitted");
        assertTrue(passes(new ActionAnswerOracle.ValuesReceived(A, List.of("b", "a"), false), erred), "at least these, in any order, with errors permitted");
        assertFalse(passes(new ActionAnswerOracle.ValuesReceived(A, List.of("a", "z"), false), seen));
    }

    @Test void theRevocationCallbacksOfAMemberAreJudgedWithTheBindingsOfThePlan() {
        var binding = new ControlLaneReport.PartitionBinding(ActionId.generated(2), "m", "moved", List.of(1));
        var revoked = new ControlLaneReport.Revocations(ID, "m", List.of(List.of(1)));
        var answer = new ActionAnswerOracle.Revocations(A, List.of(List.of(new ActionAnswerOracle.BoundPartition("moved"))));
        assertTrue(passes(answer, new ControlLaneReport(List.of(revoked, binding))));
        assertTrue(passes(new ActionAnswerOracle.Revocations(A, List.of(List.of(new ActionAnswerOracle.FixedPartition(1)))), new ControlLaneReport(List.of(revoked))));
        assertFalse(passes(new ActionAnswerOracle.Revocations(A, List.of(List.of(new ActionAnswerOracle.FixedPartition(0)))), new ControlLaneReport(List.of(revoked))), "another partition");
        assertFalse(passes(new ActionAnswerOracle.Revocations(A, List.of()), new ControlLaneReport(List.of(revoked))), "a callback where none was required");
        assertTrue(passes(new ActionAnswerOracle.Revocations(A, List.of()), new ControlLaneReport(List.of(new ControlLaneReport.Revocations(ID, "m", List.of())))));
        assertThrows(AssertionEvidenceException.class, () -> new ActionAnswerOracle(List.of(answer)).evaluate(with(new ControlLaneReport(List.of(revoked)))), "a binding the member never reported is missing evidence");
    }

    @Test void theOwnershipOfAGroupIsJudgedByEachMembersShareAndTheirUnion() {
        var seen = new ControlLaneReport(List.of(new ControlLaneReport.Assignment(ID, List.of(new ControlLaneReport.Member("a", List.of(0, 2)), new ControlLaneReport.Member("b", List.of(1))))));
        var answer = new ActionAnswerOracle.AssignmentShares(A, List.of(new ActionAnswerOracle.Share("a", 2), new ActionAnswerOracle.Share("b", 1)), List.of(0, 1, 2));
        assertTrue(passes(answer, seen));
        assertFalse(passes(new ActionAnswerOracle.AssignmentShares(A, List.of(new ActionAnswerOracle.Share("a", 1), new ActionAnswerOracle.Share("b", 2)), List.of(0, 1, 2)), seen), "another split");
        assertFalse(passes(new ActionAnswerOracle.AssignmentShares(A, List.of(new ActionAnswerOracle.Share("a", 2), new ActionAnswerOracle.Share("b", 1)), List.of(0, 1, 3)), seen), "other partitions");
        assertFalse(passes(new ActionAnswerOracle.AssignmentShares(A, List.of(new ActionAnswerOracle.Share("a", 3)), List.of(0, 1, 2)), seen), "a member the statement does not name");
        assertThrows(IllegalArgumentException.class, () -> new ActionAnswerOracle.AssignmentShares(A, List.of(new ActionAnswerOracle.Share("a", 1)), List.of(0, 1)), "the shares add up to the partitions");
    }

    @Test void anExternalConsumerMustHaveReadExactlyTheStatedValues() {
        var read = new ExternalNativeReport(List.of(new ExternalNativeReport.Receipt("r", ID, "rt", true, List.of("a", "b"), List.of())));
        assertTrue(passes(new ActionAnswerOracle.ExternalValues(A, List.of("a", "b")), read));
        assertFalse(passes(new ActionAnswerOracle.ExternalValues(A, List.of("b", "a")), read), "another order");
        assertFalse(passes(new ActionAnswerOracle.ExternalValues(A, List.of("a")), read), "a value fewer");
    }

    @Test void aGroupTransactionMustHaveConsumedTheStatedInput() {
        var processed = new ControlLaneReport(List.of(new ControlLaneReport.Processed(ID, "tx", "in", 0, 0, "to-process", "out", 0, 1, "done")));
        assertTrue(passes(new ActionAnswerOracle.ProcessedInput(A, "to-process"), processed));
        assertFalse(passes(new ActionAnswerOracle.ProcessedInput(A, "another"), processed));
    }

    /** A recovery that reprocesses the input is judged by the same statement: the wrong record is a failed claim, a recovery that was skipped consumed nothing and holds. */
    @Test void aRecoveryThatReprocessesMustHaveConsumedTheStatedInput() {
        var prior = ActionId.generated(2);
        var required = new ActionAnswerOracle.ProcessedInput(A, "to-process");
        java.util.function.Function<java.util.Optional<String>, Boolean> consumed = value -> passes(required, new TransactionResolutionReport(List.of(), List.of(new TransactionResolutionReport.Recovery("next", ID, prior, false, true, value))));
        assertTrue(consumed.apply(java.util.Optional.of("to-process")), "the required record passes");
        assertFalse(consumed.apply(java.util.Optional.of("another")), "another record is failed");
        assertFalse(consumed.apply(java.util.Optional.of("")), "an empty value is an observation, and not the required one");
        assertFalse(consumed.apply(java.util.Optional.of("   ")), "a whitespace-only value is an observation, and not the required one");
        assertTrue(passes(required, new TransactionResolutionReport(List.of(), List.of(new TransactionResolutionReport.Recovery("next", ID, prior, true, false, java.util.Optional.empty())))));
    }
}