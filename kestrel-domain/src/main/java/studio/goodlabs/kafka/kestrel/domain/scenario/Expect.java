// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.List;
import java.util.OptionalInt;
import java.util.Set;
import java.util.function.Function;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.identity.TopicRef;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;

/**
 * The statement factories of the unified authoring entry (#525, S23h): each builds the canonical assertion data for one kind of receipt, answer or read, with
 * the operation it judges left to {@link Operation#expecting}. There is one entry for every action kind; the kind-specific part is only which factory an
 * author picks, so a new action kind needs a statement factory only when it has a new kind of answer ({@link #answer} states any answer the canonical
 * assertion can hold without one).
 */
public final class Expect {
    private Expect() {}


    // ---- the values a statement is built from ----------------------------------------------------------------------------------------------------------

    /** The records, as an assertion states them. */
    public static List<ActorReadOracle.ExpectedRecord> records(List<Catalogue.ExpectedRecord> records) {
        return records.stream().map(r -> new ActorReadOracle.ExpectedRecord(r.partition(), r.offset(), r.key(), r.value())).toList();
    }
    /** A topic created, expanded, deleted or configured with this error. */
    public static ActionAnswerOracle.TopicVerdict verdict(String topic, int error) { return new ActionAnswerOracle.TopicVerdict(topic, error, java.util.Optional.empty()); }
    /** A topic whose configuration was described with this value. */
    public static ActionAnswerOracle.TopicVerdict described(String topic, String value) { return new ActionAnswerOracle.TopicVerdict(topic, 0, java.util.Optional.of(value)); }
    public static ActionAnswerOracle.EntityErrors entity(studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition entity, Set<Integer> errors) { return new ActionAnswerOracle.EntityErrors(entity, errors); }
    /** The record a poll must have returned. */
    public static ActionAnswerOracle.DeliveredRecord at(int partition, long offset, String value) { return new ActionAnswerOracle.DeliveredRecord(partition, offset, value); }
    /** The records of one partition from offset {@code from} (inclusive) to {@code to} (exclusive), valued by {@code value}. */
    public static List<ActionAnswerOracle.DeliveredRecord> run(int partition, int from, int to, java.util.function.IntFunction<String> value) {
        var records = new java.util.ArrayList<ActionAnswerOracle.DeliveredRecord>();
        for (int i = from; i < to; i++) records.add(at(partition, i, value.apply(i)));
        return records;
    }
    /** The records of one partition carrying these values from offset {@code from}. */
    public static List<ActionAnswerOracle.DeliveredRecord> run(int partition, int from, List<String> values) {
        var records = new java.util.ArrayList<ActionAnswerOracle.DeliveredRecord>();
        for (int i = 0; i < values.size(); i++) records.add(at(partition, from + i, values.get(i)));
        return records;
    }
    public static ActionAnswerOracle.TopicDelivered topicAt(String topic, int partition, long offset, String value) { return new ActionAnswerOracle.TopicDelivered(topic, partition, offset, value); }
    public static ActionAnswerOracle.RevokedPartition fixed(int partition) { return new ActionAnswerOracle.FixedPartition(partition); }
    public static ActionAnswerOracle.RevokedPartition bound(String name) { return new ActionAnswerOracle.BoundPartition(name); }
    public static ActionAnswerOracle.Share share(String actor, int count) { return new ActionAnswerOracle.Share(actor, count); }

    // ---- data reads -----------------------------------------------------------------------------------------------------------------------------------

    /** A readback of the plan topic must have returned these records, as a prefix of each partition. */
    public static Statement readback(ReadIsolation isolation, List<Catalogue.ExpectedRecord> records) {
        var stated = records(records); // copied now: the list an author keeps appending to is not the statement
        return new Statement.Read((action, topic) -> new ActorReadOracle.Prefix(action, ActorReadReport.Kind.READBACK, isolation, List.of(new ActorReadOracle.TopicPrefix(topic, stated))));
    }

    /** A read of several topics must have returned these records, per topic, as a prefix of each partition. */
    public static Statement topics(ReadIsolation isolation, List<ActorReadOracle.TopicPrefix> topics) {
        return new Statement.Read((action, topic) -> new ActorReadOracle.Prefix(action, ActorReadReport.Kind.READ_TOPICS, isolation, topics));
    }

    /** A window over one partition must have shown exactly these values, in order, and nothing else. An empty topic is the plan topic. */
    public static Statement window(ReadIsolation isolation, String windowTopic, int partition, List<String> values) {
        return new Statement.Read((action, topic) -> new ActorReadOracle.Window(action, ActorReadReport.Kind.READ_WINDOW, isolation, windowTopic.isEmpty() ? topic : windowTopic, partition, values));
    }

    /** A window over one partition that names an independent log witness must have shown exactly the values of that witness's complete log. An empty topic is the plan topic. */
    public static Statement agreesWithLog(ReadIsolation isolation, String windowTopic, int partition, String witness) {
        return new Statement.Read((action, topic) -> new ActorReadOracle.Log(action, isolation, windowTopic.isEmpty() ? topic : windowTopic, partition, witness));
    }

    /** A committed window over one partition must have shown nothing. */
    public static Statement nothingCommitted(TopicRef windowTopic, int partition) {
        return new Statement.Read((action, topic) -> new ActorReadOracle.Window(action, ActorReadReport.Kind.NO_COMMITTED_RECORDS, ReadIsolation.READ_COMMITTED, windowTopic.resolve(topic), partition, List.of()));
    }

    // ---- sends and transaction transitions -------------------------------------------------------------------------------------------------------------

    /** The send or transition must have been acknowledged. */
    public static Statement acknowledged() { return new Statement.Outcome(ClientOperationOracle.Outcome.ACKNOWLEDGED); }

    /** The send or transition must have failed. */
    public static Statement failed() { return new Statement.Outcome(ClientOperationOracle.Outcome.FAILED); }

    // ---- answers --------------------------------------------------------------------------------------------------------------------------------------

    /** Any answer the canonical assertion can hold, built for the operation it is attached to. */
    public static Statement answer(Function<ActionRef, ActionAnswerOracle.Answer> answer) { return new Statement.Answer(answer); }

    /** No send may have completed during the interval. */
    /** The explicit statement that nothing is required of what this operation answered: it is performed and its receipt reported (setup the experiment does not judge). */
    public static Statement observed() { return answer(ActionAnswerOracle.Observed::new); }
    public static Statement noCompletion() { return answer(ActionAnswerOracle.NoCompletion::new); }

    /** The commit must have been refused, with exactly this Kafka error. */
    public static Statement commitRefused(int error) { return answer(a -> new ActionAnswerOracle.CommitAttempt(a, ActionAnswerOracle.CommitResult.REFUSED, OptionalInt.of(error))); }

    /** The commit must have been refused, with any error. */
    public static Statement commitRefused() { return answer(a -> new ActionAnswerOracle.CommitAttempt(a, ActionAnswerOracle.CommitResult.REFUSED, OptionalInt.empty())); }

    /** The finalized feature must be at this level. */
    public static Statement featureLevel(int level) { return answer(a -> new ActionAnswerOracle.FeatureLevel(a, level)); }

    /** The produce attempt must have ended in this outcome, with errors among these codes. */
    public static Statement outcome(ActionAnswerOracle.AttemptOutcome outcome, Set<Integer> errorCodes) { return answer(a -> new ActionAnswerOracle.ProduceAttempt(a, outcome, errorCodes)); }

    /** The native poll must have returned no record; it recorded errors. */
    public static Statement pollEmpty() { return answer(a -> new ActionAnswerOracle.Polled(a, new ActionAnswerOracle.Empty(), ActionAnswerOracle.PollErrors.ANY)); }

    /** The poll must have returned exactly these records, per partition in order, and raised no error. */
    public static Statement delivered(List<ActionAnswerOracle.DeliveredRecord> records) {
        return answer(a -> new ActionAnswerOracle.Polled(a, new ActionAnswerOracle.Exact(records), ActionAnswerOracle.PollErrors.STRICT));
    }

    /** The poll must have returned exactly this set of values at contiguous offsets from zero of one partition, in any order, and raised no error. */
    public static Statement deliveredUnordered(List<ActionAnswerOracle.DeliveredRecord> records) {
        return answer(a -> new ActionAnswerOracle.Polled(a, new ActionAnswerOracle.UnorderedValues(records), ActionAnswerOracle.PollErrors.STRICT));
    }

    public static Statement listOffset(long offset) { return answer(a -> new ActionAnswerOracle.ListOffset(a, offset)); }
    public static Statement epochEndOffset(long endOffset) { return answer(a -> new ActionAnswerOracle.EpochEndOffset(a, endOffset)); }
    public static Statement memberError(int error) { return answer(a -> new ActionAnswerOracle.MemberError(a, error)); }
    public static Statement offsetCommit(int error) { return answer(a -> new ActionAnswerOracle.OffsetCommit(a, error)); }
    public static Statement offsetFetch(int error, long offset) { return answer(a -> new ActionAnswerOracle.OffsetFetch(a, error, offset)); }
    public static Statement commitSucceeded() { return answer(a -> new ActionAnswerOracle.CommitAttempt(a, ActionAnswerOracle.CommitResult.SUCCEEDED, OptionalInt.empty())); }
    /** The consumer must have reported no background error. */
    public static Statement noConsumerErrors() { return answer(a -> new ActionAnswerOracle.ConsumerErrors(a, OptionalInt.empty(), false)); }
    public static Statement consumerError(int error, boolean nonRetriable) { return answer(a -> new ActionAnswerOracle.ConsumerErrors(a, OptionalInt.of(error), nonRetriable)); }
    public static Statement throttle(int millis) { return answer(a -> new ActionAnswerOracle.Throttle(a, OptionalInt.of(millis))); }
    public static Statement throttleObserved() { return answer(a -> new ActionAnswerOracle.Throttle(a, OptionalInt.empty())); }
    public static Statement topics(ActionAnswerOracle.TopicVerdict... verdicts) { return answer(a -> new ActionAnswerOracle.TopicVerdicts(a, List.of(verdicts))); }
    public static Statement produceAttempt(ActionAnswerOracle.AttemptOutcome outcome, Set<Integer> errorCodes) { return outcome(outcome, errorCodes); }
    public static Statement batch(ActionAnswerOracle.EntityErrors... entities) { return answer(a -> new ActionAnswerOracle.BatchProduce(a, List.of(entities))); }
    public static Statement offsetStaged() { return answer(ActionAnswerOracle.OffsetStaged::new); }
    public static Statement pipelineQuiet() { return answer(ActionAnswerOracle.PipelineQuiet::new); }
    public static Statement timed(int minimumMillis) { return answer(a -> new ActionAnswerOracle.TimedProduce(a, minimumMillis, OptionalInt.empty(), OptionalInt.empty())); }
    public static Statement timed(int minimumMillis, OptionalInt maximumExclusiveMillis, OptionalInt throttleMillis) { return answer(a -> new ActionAnswerOracle.TimedProduce(a, minimumMillis, maximumExclusiveMillis, throttleMillis)); }
    public static Statement stableOffset(int partitionError, java.util.OptionalLong offset) { return answer(a -> new ActionAnswerOracle.StableOffset(a, partitionError, offset)); }
    public static Statement resolutionAbortClean() { return answer(a -> new ActionAnswerOracle.ResolutionAbort(a, true)); }
    public static Statement resolutionAbortObserved() { return answer(a -> new ActionAnswerOracle.ResolutionAbort(a, false)); }
    public static Statement keyedDestinations(List<Integer> partitions) { return answer(a -> new ActionAnswerOracle.KeyedDestinations(a, partitions)); }
    public static Statement polled(ActionAnswerOracle.Delivery delivery, ActionAnswerOracle.PollErrors errors) { return answer(a -> new ActionAnswerOracle.Polled(a, delivery, errors)); }
    public static Statement delivered(List<ActionAnswerOracle.DeliveredRecord> records, ActionAnswerOracle.PollErrors errors) { return polled(new ActionAnswerOracle.Exact(records), errors); }
    public static Statement deliveredPrefix(List<ActionAnswerOracle.DeliveredRecord> records) { return polled(new ActionAnswerOracle.Prefix(records), ActionAnswerOracle.PollErrors.STRICT); }
    public static Statement deliveredPositions(List<ActionAnswerOracle.DeliveredRecord> records) { return polled(new ActionAnswerOracle.Positions(records), ActionAnswerOracle.PollErrors.STRICT); }
    public static Statement pollError(int error) { return polled(new ActionAnswerOracle.ErrorOnly(error), ActionAnswerOracle.PollErrors.STRICT); }
    public static Statement pollNonEmpty() { return polled(new ActionAnswerOracle.NonEmpty(), ActionAnswerOracle.PollErrors.STRICT); }
    public static Statement pollContains(String value) { return polled(new ActionAnswerOracle.Contains(value), ActionAnswerOracle.PollErrors.ANY); }
    public static Statement pollUnrestricted() { return polled(new ActionAnswerOracle.Unrestricted(), ActionAnswerOracle.PollErrors.ANY); }
    public static Statement topicDelivery(boolean tolerateErrors, ActionAnswerOracle.TopicDelivered... records) { return answer(a -> new ActionAnswerOracle.TopicDelivery(a, List.of(records), tolerateErrors)); }
    public static Statement valuesExactly(List<String> values) { return answer(a -> new ActionAnswerOracle.ValuesReceived(a, values, true)); }
    public static Statement valuesIncluding(List<String> values) { return answer(a -> new ActionAnswerOracle.ValuesReceived(a, values, false)); }
    public static Statement revocations(List<List<ActionAnswerOracle.RevokedPartition>> events) { return answer(a -> new ActionAnswerOracle.Revocations(a, events)); }
    public static Statement assignment(List<ActionAnswerOracle.Share> shares, List<Integer> partitions) { return answer(a -> new ActionAnswerOracle.AssignmentShares(a, shares, partitions)); }
    public static Statement externalValues(List<String> values) { return answer(a -> new ActionAnswerOracle.ExternalValues(a, values)); }
    public static Statement processedInput(String input) { return answer(a -> new ActionAnswerOracle.ProcessedInput(a, input)); }

    // ---- exact-wire responses -------------------------------------------------------------------------------------------------------------------------

    private static Statement wire(Function<ActionRef, studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle.Expected> of) { return new Statement.Wire(of); }

    private static final studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle.Match EXACT = studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle.Match.EXACT;

    /** The response must be exactly the error {@code code} (the only error the response states). */
    public static Statement wireError(studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport.Kind kind, int code) {
        return wire(a -> new studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle.Expected(a, kind, EXACT, List.of(code), java.util.OptionalLong.empty()));
    }

    /** A successful ListOffsets or group offset fetch that answers exactly {@code offset}. */
    public static Statement wireAnswers(studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport.Kind kind, long offset) {
        return wire(a -> new studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle.Expected(a, kind, EXACT, List.of(0), java.util.OptionalLong.of(offset)));
    }

    /** The routing exchange of a group and a transaction coordinator: the two errors its two answers must have. */
    public static Statement wireRouting(int groupError, int transactionError) {
        return wire(a -> new studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle.Expected(a, studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport.Kind.ROUTING, EXACT, List.of(groupError, transactionError), java.util.OptionalLong.empty()));
    }

    /** Any error but success. */
    public static Statement wireRefused(studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport.Kind kind) {
        return wire(a -> new studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle.Expected(a, kind, studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle.Match.NONZERO, List.of(), java.util.OptionalLong.empty()));
    }

    /** Whatever the response is: the exchange is observed, never judged. */
    public static Statement wireObserved(studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport.Kind kind) {
        return wire(a -> new studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle.Expected(a, kind, studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle.Match.ANY, List.of(), java.util.OptionalLong.empty()));
    }

    /** The Metadata answer must carry this topic error, these partitions and these absent brokers. */
    public static Statement metadata(int topicError, List<ActionAnswerOracle.MetadataPartition> partitions, List<Integer> absentBrokers) {
        return answer(a -> new ActionAnswerOracle.Metadata(a, topicError, partitions, absentBrokers));
    }
}
