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
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;

/**
 * The incremental receipt admission of a host-driven binding (#525, S7b): the same rules as the whole completion, applied to the prefix of the
 * plan as each receipt is reported, so a receipt that is missing, foreign or malformed is refused the moment it is reported and never later
 * explained away by a later one.
 */
class ActorReportAdmitTest {
    private static final ActionId OPEN = ActionId.generated(1), SEND = ActionId.generated(2), ACKS = ActionId.generated(3), READ = ActionId.generated(4),
            PRODUCE = ActionId.generated(5), CLOSE = ActionId.generated(6);

    private static ActorWorkload plan() {
        return new PlanBuilder().operations(List.of(
                new ActorWorkload.Open("w"),
                new ActorWorkload.QueueProduce("w", List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(0), "a"))),
                new ActorWorkload.AwaitAcks("w", 5000),
                new ActorWorkload.Readback(ReadIsolation.READ_UNCOMMITTED, List.of(new ActorWorkload.ReadExtent(0, 1))),
                new ActorWorkload.Produce("w", List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(0), "b"))),
                new ActorWorkload.Close("w"))).build("t",List.of(ActorWorkload.Actor.idempotentProducer("w")));
    }

    private static ClientOperationReport acknowledged(String value, String error) {
        return new ClientOperationReport(List.of(new ClientOperationReport.Produced(ACKS, "w",
                List.of(new ClientOperationReport.Ack("t", 0, error.isEmpty() ? 0 : -1, null, value, error)))));
    }

    private static ActorReadReport read(ReadIsolation isolation, String... values) {
        var seen = new ArrayList<ActorReadReport.ObservedRecord>();
        for (int i = 0; i < values.length; i++) seen.add(new ActorReadReport.ObservedRecord("t", 0, i, null, values[i]));
        return new ActorReadReport(List.of(new ActorReadReport.Read(READ, ActorReadReport.Kind.READBACK, isolation, 0, seen)));
    }

    @Test void anActionWithNoReceiptFamilyIsAdmittedWithNoReceiptAndRefusedOneThatIsNotItsOwn() {
        var plan = plan();
        var produced = new studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport(List.of(new studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport.Produced(PRODUCE, "w",
                List.of(new studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport.Ack("t", 0, 1, null, "b", "")))));
        var earlier = List.<WorkloadObservations>of(acknowledged("a", ""), read(ReadIsolation.READ_UNCOMMITTED, "a"), produced);
        assertDoesNotThrow(() -> ActorReportContract.admit(plan, OPEN, List.of()));
        assertDoesNotThrow(() -> ActorReportContract.admit(plan, SEND, List.of()), "queued sends are not yet an undrained scope");
        // Produce (which reports what it sent) and Close are reached only after the receipts of the actions before them
        assertDoesNotThrow(() -> ActorReportContract.admit(plan, PRODUCE, earlier));
        assertDoesNotThrow(() -> ActorReportContract.admit(plan, CLOSE, earlier));
        var foreign = assertThrows(IllegalArgumentException.class, () -> ActorReportContract.admit(plan, OPEN, List.of(acknowledged("a", ""))));
        assertTrue(foreign.getMessage().contains("not yet reached"), foreign.getMessage());
    }

    @Test void anActionThatRequiresAReceiptIsNeverAdmittedWithout() {
        var plan = plan();
        assertThrows(IllegalArgumentException.class, () -> ActorReportContract.admit(plan, ACKS, List.of()), "the acknowledgments were not reported");
        assertThrows(IllegalArgumentException.class, () -> ActorReportContract.admit(plan, READ, List.of(acknowledged("a", ""))), "no read receipt");
        assertDoesNotThrow(() -> ActorReportContract.admit(plan, ACKS, List.of(acknowledged("a", ""))));
        assertDoesNotThrow(() -> ActorReportContract.admit(plan, READ, List.of(acknowledged("a", ""), read(ReadIsolation.READ_UNCOMMITTED, "a"))));
    }

    @Test void aMalformedReceiptIsRefusedAsItIsReported() {
        var plan = plan();
        assertThrows(IllegalArgumentException.class, () -> ActorReportContract.admit(plan, ACKS, List.of(acknowledged("not-what-was-queued", ""))),
                "an acknowledgment of a value that was never queued");
        assertDoesNotThrow(() -> ActorReportContract.admit(plan, ACKS, List.of(acknowledged("a", "boom"))),
                "a callback that failed is an honest observation of the send: admitted, and judged by the definition (the ClientOperationOracle the definition states for the await)");
        // A read at another isolation than the action's is another action's receipt shape: still a read for this action
        assertDoesNotThrow(() -> ActorReportContract.admit(plan, READ, List.of(acknowledged("a", ""), read(ReadIsolation.READ_COMMITTED, "a"))),
                "the isolation of a read is judged by the oracle on its records, not by admission");
    }

    @Test void aPlanIsAdmittedOnlyForTheActionsWhoseReceiptsTheContractCanEnforceOneAtATime() {
        assertTrue(ActorReportContract.admitsIncrementally(new ActorWorkload.Open("w")));
        assertTrue(ActorReportContract.admitsIncrementally(new ActorWorkload.Readback(ReadIsolation.READ_COMMITTED, List.of(new ActorWorkload.ReadExtent(0, 1)))));
        assertTrue(ActorReportContract.admitsIncrementally(new ActorWorkload.WireProduce("wire", 0, 7, "v", 1000)), "an exact-wire request holds no expectation, so its response is admitted as it is reported");
        assertTrue(ActorReportContract.admitsIncrementally(new ActorWorkload.PollRecords("reader", 1, 1000)), "a poll holds no expectation: its receipt is admitted as it is reported");
        assertFalse(ActorReportContract.admitsIncrementally(new ActorWorkload.Checkpoint("c")), "a checkpoint is the engine's, never reported");
    }

    @Test void anExactMetadataAnswerIsAdmittedAsItIsReportedWhateverItShowsAndJudgedByTheDefinition() {
        var probe = ActorWorkload.Actor.wire("probe");
        var expected = new ActorWorkload.WireMetadata("probe","t",12,20000);
        var plan = new PlanBuilder().operations(List.of(new ActorWorkload.Open("probe"), expected, new ActorWorkload.Close("probe"))).build("t",List.of(probe));
        var meta = ActionId.generated(2);
        assertTrue(ActorReportContract.admitsIncrementally(expected));
        java.util.function.Function<Integer, WorkloadObservations> answer = errorOfPartition -> new studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolExchangeReport(List.of(
                new studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolExchangeReport.Metadata("probe", meta, "t", 0, List.of(
                        new studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolExchangeReport.Partition(0, errorOfPartition, 1, List.of(1), List.of())), List.of(1), "", java.util.OptionalInt.empty())));
        assertDoesNotThrow(() -> ActorReportContract.admit(plan, meta, List.of(answer.apply(0))));
        assertThrows(IllegalArgumentException.class, () -> ActorReportContract.admit(plan, meta, List.of()), "the answer was never reported");
        assertDoesNotThrow(() -> ActorReportContract.admit(plan, meta, List.of(answer.apply(3))),
                "an answer that is not the one the experiment requires is an honest observation: the definition's assertion judges it, admission never does");
    }

    /**
     * An exact-wire request is the input (#525, S21): the response a performer reports is admitted for its shape and attribution, whatever its error code,
     * and whether that is the code the experiment requires is the definition's assertion, so a refusal is an honest observation and never an invalid report.
     */
    @Test void anExactWireResponseIsAdmittedAsItIsReportedWhateverItsErrorAndIsNeverSynthesised() {
        var plan = new PlanBuilder().operations(List.of(new ActorWorkload.Open("w"), new ActorWorkload.WireConnect("w", 0, 1000),
                new ActorWorkload.WireProduce("w", 0, 7, "v", 1000), new ActorWorkload.Close("w"))).build("t",List.of(ActorWorkload.Actor.wire("w")));
        var produce = ActionId.generated(3);
        java.util.function.Function<Integer, WorkloadObservations> response = code -> new studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport(List.of(
                new studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport.Response(produce, studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport.Kind.PRODUCE, List.of(code), java.util.OptionalLong.empty())));
        assertDoesNotThrow(() -> ActorReportContract.admit(plan, produce, List.of(response.apply(0))));
        assertDoesNotThrow(() -> ActorReportContract.admit(plan, produce, List.of(response.apply(10))), "a refusal is observed, not malformed");
        assertThrows(IllegalArgumentException.class, () -> ActorReportContract.admit(plan, produce, List.of()), "a skipped exchange has no response");
        assertThrows(IllegalArgumentException.class, () -> ActorReportContract.admit(plan, ActionId.generated(2), List.of(response.apply(0))), "a response for an action that has none");
        assertThrows(IllegalArgumentException.class, () -> ActorReportContract.admit(plan, produce, List.of(new studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport(List.of(
                new studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport.Response(produce, studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport.Kind.GROUP, List.of(0), java.util.OptionalLong.empty()))))),
                "a response of another kind");
    }

    /** The multi-partition offset requests name partitions (and the offsets a commit asks for) and nothing else: the answer each must give is the definition's assertion (#525, S21). */
    @Test void aPartitionedOffsetReceiptIsAdmittedForExactlyTheRequestsPartitionsWhateverTheyAnswered() {
        var plan = new PlanBuilder().operations(List.of(new ActorWorkload.Open("c"),
                new ActorWorkload.GroupExchange("c", ActorWorkload.GroupOperation.DISCOVER, java.util.OptionalLong.empty(), false, 1000, "w"),
                new ActorWorkload.PartitionedOffsetCommit("c", List.of(new ActorWorkload.CommitOffset(0, 5), new ActorWorkload.CommitOffset(1, 6)), 1000), new ActorWorkload.Close("c"))).build("t",List.of(ActorWorkload.Actor.classicGroupWire("c", "g")));
        var commit = ActionId.generated(3);
        assertTrue(ActorReportContract.admitsIncrementally(plan.find(studio.goodlabs.kafka.kestrel.domain.identity.ActionRef.generated(3)).orElseThrow()));
        java.util.function.Function<Integer, WorkloadObservations> receipt = secondError -> new studio.goodlabs.kafka.kestrel.domain.assertion.PartitionedOffsetReport(List.of(
                new studio.goodlabs.kafka.kestrel.domain.assertion.PartitionedOffsetReport.Receipt("c", commit, "t", List.of(
                        new studio.goodlabs.kafka.kestrel.domain.kafka.PartitionOffsetResult(0, 5, 0, false), new studio.goodlabs.kafka.kestrel.domain.kafka.PartitionOffsetResult(1, 6, secondError, false)))));
        assertDoesNotThrow(() -> ActorReportContract.admit(plan, commit, List.of(receipt.apply(-1))), "a partition the broker refused is an observation");
        assertThrows(IllegalArgumentException.class, () -> ActorReportContract.admit(plan, commit, List.of()), "a skipped request has no receipt");
        assertThrows(IllegalArgumentException.class, () -> ActorReportContract.admit(plan, commit, List.of(new studio.goodlabs.kafka.kestrel.domain.assertion.PartitionedOffsetReport(List.of(
                new studio.goodlabs.kafka.kestrel.domain.assertion.PartitionedOffsetReport.Receipt("c", commit, "t", List.of(new studio.goodlabs.kafka.kestrel.domain.kafka.PartitionOffsetResult(0, 5, 0, false))))))),
                "a receipt that names other partitions than the request");
        assertThrows(IllegalArgumentException.class, () -> ActorReportContract.admit(plan, commit, List.of(new studio.goodlabs.kafka.kestrel.domain.assertion.PartitionedOffsetReport(List.of(
                new studio.goodlabs.kafka.kestrel.domain.assertion.PartitionedOffsetReport.Receipt("c", commit, "audit", List.of(
                        new studio.goodlabs.kafka.kestrel.domain.kafka.PartitionOffsetResult(0, 5, 0, false), new studio.goodlabs.kafka.kestrel.domain.kafka.PartitionOffsetResult(1, 6, 0, false))))))),
                "a receipt that names another topic than the request addressed (the primary topic here)");
    }

    @Test void aPartitionedOffsetRequestThatNamesATopicIsAnsweredByAReceiptThatNamesThatTopic() {
        var plan = new PlanBuilder().operations(List.of(new ActorWorkload.Open("c"),
                new ActorWorkload.GroupExchange("c", ActorWorkload.GroupOperation.DISCOVER, java.util.OptionalLong.empty(), false, 1000, "w"),
                new ActorWorkload.PartitionedOffsetCommit("c", List.of(new ActorWorkload.CommitOffset(0, 5)), 1000, studio.goodlabs.kafka.kestrel.domain.identity.TopicRef.named("audit")),
                new ActorWorkload.Close("c"))).build("t",List.of(ActorWorkload.Actor.classicGroupWire("c", "g")));
        var commit = ActionId.generated(3);
        java.util.function.Function<String, WorkloadObservations> receipt = topic -> new studio.goodlabs.kafka.kestrel.domain.assertion.PartitionedOffsetReport(List.of(
                new studio.goodlabs.kafka.kestrel.domain.assertion.PartitionedOffsetReport.Receipt("c", commit, topic, List.of(new studio.goodlabs.kafka.kestrel.domain.kafka.PartitionOffsetResult(0, 5, 0, false)))));
        assertDoesNotThrow(() -> ActorReportContract.admit(plan, commit, List.of(receipt.apply("audit"))), "the receipt names the topic the request addressed");
        assertThrows(IllegalArgumentException.class, () -> ActorReportContract.admit(plan, commit, List.of(receipt.apply("t"))), "an answer for the primary topic is not the answer for audit");
        assertThrows(IllegalArgumentException.class, () -> ActorReportContract.admit(plan, commit, List.of(receipt.apply("other"))), "an answer for another topic");
    }

    @Test void anUnknownActionIsRefused() {
        assertThrows(IllegalArgumentException.class, () -> ActorReportContract.admit(plan(), ActionId.generated(99), List.of()));
    }
    /**
     * The outcome of a native Produce attempt is admitted as it is reported (#525, S21): the receipt must answer its own attempt, name the topic and partition the
     * request addressed and never claim success from the client's own failure callback; whether the attempt had to succeed is the definition's statement.
     */
    @Test void aProduceAttemptsOutcomeIsAdmittedAsItIsReportedForItsOwnRequestWhateverBecameOfItAndRefusedWhenMalformedOrMissing() {
        var plan = new PlanBuilder().operations(List.of(new ActorWorkload.Open("w"),
                new ActorWorkload.ProduceAttempt("w", new ActorWorkload.Record(new ActorWorkload.Fixed(0), "x"), 5000, 0), new ActorWorkload.Close("w"))).build("t",List.of(ActorWorkload.Actor.idempotentProducer("w")));
        var attempt = ActionId.generated(2);
        assertTrue(ActorReportContract.admitsIncrementally(new ActorWorkload.ProduceAttempt("w", new ActorWorkload.Record(new ActorWorkload.Fixed(0), "x"), 5000, 0)));
        java.util.function.BiFunction<String, Boolean, WorkloadObservations> outcome = (topic, succeeded) -> new studio.goodlabs.kafka.kestrel.domain.assertion.ProducerOutcomeReport(List.of(
                new studio.goodlabs.kafka.kestrel.domain.assertion.ProducerOutcomeReport.Attempt("w", attempt, topic, 0, succeeded, succeeded ? "" : "boom", java.util.OptionalInt.empty(), false)));
        assertDoesNotThrow(() -> ActorReportContract.admit(plan, attempt, List.of(outcome.apply("t", true))));
        assertDoesNotThrow(() -> ActorReportContract.admit(plan, attempt, List.of(outcome.apply("t", false))), "a failed attempt is an honest observation");
        assertThrows(IllegalArgumentException.class, () -> ActorReportContract.admit(plan, attempt, List.of()), "an attempt that was never reported is a skipped one");
        assertThrows(IllegalArgumentException.class, () -> ActorReportContract.admit(plan, attempt, List.of(outcome.apply("another", true))), "an attempt at another topic than the request addressed");
        assertThrows(IllegalArgumentException.class, () -> ActorReportContract.admit(plan, ActionId.generated(1), List.of(outcome.apply("t", true))), "an outcome for an action that has none");
    }
    /** A poll window is admitted when it is joined: its receipt names its own start, which a prefix of the plan carries, and covers at least the interval it was started for (#525, S21). */
    @Test void aPollWindowIsAdmittedWhenItIsJoinedForItsOwnStartAndItsWholeIntervalAndRefusedOtherwise() {
        var plan = new PlanBuilder().operations(List.of(new ActorWorkload.Open("r"), new ActorWorkload.StartPollWindow("r", 4000),
                new ActorWorkload.JoinPollWindow("r"), new ActorWorkload.Close("r"))).build("t",List.of(ActorWorkload.Actor.subscribedConsumer("r")));
        var start = ActionId.generated(2);
        var join = ActionId.generated(3);
        assertTrue(ActorReportContract.admitsIncrementally(new ActorWorkload.StartPollWindow("r", 4000)));
        assertTrue(ActorReportContract.admitsIncrementally(new ActorWorkload.JoinPollWindow("r")));
        java.util.function.BiFunction<ActionId, Long, WorkloadObservations> window = (from, elapsed) -> new studio.goodlabs.kafka.kestrel.domain.assertion.NativeConsumerReport(List.of(
                new studio.goodlabs.kafka.kestrel.domain.assertion.NativeConsumerReport.Window("r", join, from, elapsed, 3)));
        assertDoesNotThrow(() -> ActorReportContract.admit(plan, start, List.of()), "the start of a window has no receipt of its own");
        assertDoesNotThrow(() -> ActorReportContract.admit(plan, join, List.of(window.apply(start, 4000L))));
        assertThrows(IllegalArgumentException.class, () -> ActorReportContract.admit(plan, join, List.of()), "a window that was never joined");
        assertThrows(IllegalArgumentException.class, () -> ActorReportContract.admit(plan, join, List.of(window.apply(start, 3999L))), "a window shorter than the interval it was started for");
        assertThrows(IllegalArgumentException.class, () -> ActorReportContract.admit(plan, join, List.of(window.apply(ActionId.generated(1), 4000L))), "a window that names another action as its start");
    }
    /** A window compared with a named witness of the log has the receipt every read has, keyed by its action: admitted when it is read for its whole interval, whatever it saw (#525, S23). */
    @Test void aWindowAgainstANamedLogWitnessHasTheOrdinaryReadReceiptAndIsAdmittedForItsWholeIntervalWhateverItSawAndRefusedOtherwise() {
        var window = new ActorWorkload.ReadValuesWindow(0, ReadIsolation.READ_UNCOMMITTED, 4000, "durable");
        var plan = new PlanBuilder().operations(List.of(new ActorWorkload.Open("w"), window, new ActorWorkload.Close("w"))).build("t",List.of(ActorWorkload.Actor.producer("w", 1)));
        var read = ActionId.generated(2);
        assertTrue(ActorReportContract.admitsIncrementally(window));
        java.util.function.BiFunction<String, Long, WorkloadObservations> report = (topic, elapsed) -> new studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport(List.of(
                new studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport.Read(read, studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport.Kind.READ_WINDOW, ReadIsolation.READ_UNCOMMITTED, elapsed,
                        List.of(new studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport.ObservedRecord(topic, 0, 0, null, "a")))));
        assertDoesNotThrow(() -> ActorReportContract.admit(plan, read, List.of(report.apply("t", 4000L))));
        assertThrows(IllegalArgumentException.class, () -> ActorReportContract.admit(plan, read, List.of()), "a window that was never reported");
        assertThrows(IllegalArgumentException.class, () -> ActorReportContract.admit(plan, read, List.of(report.apply("t", 3999L))), "a window read for less than its interval");
        assertThrows(IllegalArgumentException.class, () -> ActorReportContract.admit(plan, read, List.of(report.apply("another", 4000L))), "a read of a topic the window does not address");
    }

    /**
     * The receipt of a native resolution is known only when its settlement may have aborted (#525, S21): the settlement reports it, the resolution reports nothing where it
     * stands, and the receipt names no settling action because that is a fact of the plan and no observation.
     */
    @Test void theReceiptOfANativeResolutionIsReportedByItsSettlementAndNeverWhereTheResolutionStands() {
        var plan = new PlanBuilder().operations(List.of(new ActorWorkload.Open("w"), new ActorWorkload.BeginTransaction("w"),
                new ActorWorkload.ResolveTransaction("w", java.util.Optional.empty(), 0, 0, 5000, false, 5000), new ActorWorkload.SettleTransaction("w", studio.goodlabs.kafka.kestrel.domain.identity.ActionRef.generated(3)),
                new ActorWorkload.Close("w"))).build("t",List.of(ActorWorkload.Actor.transactionalProducer("w", "tx")));
        var begin = ActionId.generated(2); var resolve = ActionId.generated(3); var settle = ActionId.generated(4);
        var began = new studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport(List.of(new studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport.Began(begin, "w", java.util.Optional.empty(), "")));
        var resolution = new studio.goodlabs.kafka.kestrel.domain.assertion.TransactionResolutionReport(List.of(new studio.goodlabs.kafka.kestrel.domain.assertion.TransactionResolutionReport.Resolution(
                "w", resolve, false, "", true, true, "", false, "")), List.of());
        assertDoesNotThrow(() -> ActorReportContract.admit(plan, resolve, List.<WorkloadObservations>of(began)), "the resolution reports nothing where it stands");
        assertThrows(IllegalArgumentException.class, () -> ActorReportContract.admit(plan, resolve, List.of(began, resolution)), "its receipt is the settlement's to report");
        assertDoesNotThrow(() -> ActorReportContract.admit(plan, settle, List.of(began, resolution)));
        assertThrows(IllegalArgumentException.class, () -> ActorReportContract.admit(plan, settle, List.<WorkloadObservations>of(began)), "the settlement completes the resolution: without its receipt the run is invalid");
        assertTrue(ActorReportContract.receiptSubject(settle, plan.actions().get(3).action()).equals(java.util.Optional.of(resolve)));
        assertTrue(ActorReportContract.receiptSubject(resolve, plan.actions().get(2).action()).isEmpty());
    }

    /** The receipt of an outstanding request is known only when its await joins it, so the await reports it and the start reports nothing. */
    @Test void theReceiptOfAnOutstandingRequestIsReportedByItsAwaitAndNeverByItsStart() {
        var startAction = new ActorWorkload.MemberRequest("c", ActorWorkload.MemberOperation.JOIN, "m", "", true, 5000);
        var awaitAction = new ActorWorkload.AwaitMemberRequest("c", studio.goodlabs.kafka.kestrel.domain.identity.ActionRef.generated(1));
        var start = ActionId.generated(1); var await = ActionId.generated(2);
        var started = new java.util.LinkedHashMap<ActionId, ActorWorkload.Action>(); started.put(start, startAction);
        var awaited = new java.util.LinkedHashMap<>(started); awaited.put(await, awaitAction);
        var member = new studio.goodlabs.kafka.kestrel.domain.assertion.OutstandingRequestReport.Member("c", start, "m", java.util.OptionalInt.empty(), 0, "m", java.util.OptionalInt.of(1));
        assertDoesNotThrow(() -> ActorReceiptFamilies.outstanding(started, List.of(), List.of(), false), "the start reports nothing where it stands");
        assertThrows(IllegalArgumentException.class, () -> ActorReceiptFamilies.outstanding(started, List.of(member), List.of(), false), "a receipt reported before the await joins the request");
        assertDoesNotThrow(() -> ActorReceiptFamilies.outstanding(awaited, List.of(member), List.of(), false));
        assertThrows(IllegalArgumentException.class, () -> ActorReceiptFamilies.outstanding(awaited, List.of(), List.of(), false), "an await with no receipt of its start is a request that was skipped");
        assertThrows(IllegalArgumentException.class, () -> ActorReceiptFamilies.outstanding(awaited, List.of(new studio.goodlabs.kafka.kestrel.domain.assertion.OutstandingRequestReport.Member(
                "c", await, "m", java.util.OptionalInt.empty(), 0, "", java.util.OptionalInt.empty())), List.of(), false), "the receipt names the start and no other action");
        assertTrue(ActorReportContract.receiptSubject(await, awaitAction).equals(java.util.Optional.of(start)));
        assertTrue(ActorReportContract.receiptSubject(start, startAction).isEmpty());
    }
}
