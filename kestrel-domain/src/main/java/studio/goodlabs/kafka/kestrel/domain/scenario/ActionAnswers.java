// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle.Answer;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;

/**
 * What an authored plan requires of the answer to each of its client operations (consolidation design 8, #525 S21): the request (the action)
 * holds none of it, and this collects it, beside the plan, into the one {@link ActionAnswerOracle} the definition states. An author adds the
 * request to the plan and states its answer with the {@link ActionRef} the plan handed back, so the request and the expectation are two
 * statements that never share a record.
 */
public final class ActionAnswers {
    private final List<Answer> answers = new ArrayList<>();

    public ActionAnswers add(Answer answer) { answers.add(answer); return this; }

    public ActionAnswers listOffset(ActionRef action, long offset) { return add(new ActionAnswerOracle.ListOffset(action, offset)); }
    public ActionAnswers epochEndOffset(ActionRef action, long endOffset) { return add(new ActionAnswerOracle.EpochEndOffset(action, endOffset)); }
    public ActionAnswers memberError(ActionRef action, int error) { return add(new ActionAnswerOracle.MemberError(action, error)); }
    public ActionAnswers offsetCommit(ActionRef action, int error) { return add(new ActionAnswerOracle.OffsetCommit(action, error)); }
    public ActionAnswers offsetFetch(ActionRef action, int error, long offset) { return add(new ActionAnswerOracle.OffsetFetch(action, error, offset)); }
    /** The commit must have been refused, with any error. */
    public ActionAnswers commitRefused(ActionRef action) { return add(new ActionAnswerOracle.CommitAttempt(action, ActionAnswerOracle.CommitResult.REFUSED, OptionalInt.empty())); }
    /** The commit must have been refused with exactly this Kafka error. */
    public ActionAnswers commitRefused(ActionRef action, int error) { return add(new ActionAnswerOracle.CommitAttempt(action, ActionAnswerOracle.CommitResult.REFUSED, OptionalInt.of(error))); }
    public ActionAnswers commitSucceeded(ActionRef action) { return add(new ActionAnswerOracle.CommitAttempt(action, ActionAnswerOracle.CommitResult.SUCCEEDED, OptionalInt.empty())); }
    /** The consumer must have reported no background error. */
    public ActionAnswers noConsumerErrors(ActionRef action) { return add(new ActionAnswerOracle.ConsumerErrors(action, OptionalInt.empty(), false)); }
    public ActionAnswers consumerError(ActionRef action, int error, boolean nonRetriable) { return add(new ActionAnswerOracle.ConsumerErrors(action, OptionalInt.of(error), nonRetriable)); }
    public ActionAnswers throttle(ActionRef action, int millis) { return add(new ActionAnswerOracle.Throttle(action, OptionalInt.of(millis))); }
    public ActionAnswers throttleObserved(ActionRef action) { return add(new ActionAnswerOracle.Throttle(action, OptionalInt.empty())); }
    /** A topic created, expanded, deleted or configured with this error. */
    public static ActionAnswerOracle.TopicVerdict verdict(String topic, int error) { return new ActionAnswerOracle.TopicVerdict(topic, error, Optional.empty()); }
    /** A topic whose configuration was described with this value. */
    public static ActionAnswerOracle.TopicVerdict described(String topic, String value) { return new ActionAnswerOracle.TopicVerdict(topic, 0, Optional.of(value)); }
    public ActionAnswers topics(ActionRef action, ActionAnswerOracle.TopicVerdict... verdicts) { return add(new ActionAnswerOracle.TopicVerdicts(action, List.of(verdicts))); }
    public ActionAnswers metadata(ActionRef action, int topicError, List<ActionAnswerOracle.MetadataPartition> partitions, List<Integer> absentBrokers) {
        return add(new ActionAnswerOracle.Metadata(action, topicError, partitions, absentBrokers));
    }
    public ActionAnswers outcome(ActionRef action, ActionAnswerOracle.AttemptOutcome outcome, Set<Integer> errorCodes) { return add(new ActionAnswerOracle.ProduceAttempt(action, outcome, errorCodes)); }
    public static ActionAnswerOracle.EntityErrors entity(TopicPartition entity, Set<Integer> errors) { return new ActionAnswerOracle.EntityErrors(entity, errors); }
    public ActionAnswers batch(ActionRef action, ActionAnswerOracle.EntityErrors... entities) { return add(new ActionAnswerOracle.BatchProduce(action, List.of(entities))); }

    /** Every callback the awaiting action drains must have been an acknowledgment. */
    public ActionAnswers allAcknowledged(ActionRef action) { return add(new ActionAnswerOracle.AllAcknowledged(action)); }
    /** No send may have completed during the interval. */
    public ActionAnswers noCompletion(ActionRef action) { return add(new ActionAnswerOracle.NoCompletion(action)); }
    /** Both requests staging the offset in the transaction must have succeeded. */
    public ActionAnswers offsetStaged(ActionRef action) { return add(new ActionAnswerOracle.OffsetStaged(action)); }
    /** The quiet step must have seen no response. */
    public ActionAnswers pipelineQuiet(ActionRef action) { return add(new ActionAnswerOracle.PipelineQuiet(action)); }
    public ActionAnswers featureLevel(ActionRef action, int level) { return add(new ActionAnswerOracle.FeatureLevel(action, level)); }
    /** The acknowledged Produce took at least {@code minimumMillis}, with no other time or throttle stated. */
    public ActionAnswers timed(ActionRef action, int minimumMillis) { return add(new ActionAnswerOracle.TimedProduce(action, minimumMillis, OptionalInt.empty(), OptionalInt.empty())); }
    public ActionAnswers timed(ActionRef action, int minimumMillis, OptionalInt maximumExclusiveMillis, OptionalInt throttleMillis) { return add(new ActionAnswerOracle.TimedProduce(action, minimumMillis, maximumExclusiveMillis, throttleMillis)); }
    public ActionAnswers stableOffset(ActionRef action, int partitionError, java.util.OptionalLong offset) { return add(new ActionAnswerOracle.StableOffset(action, partitionError, offset)); }

    /** The abort the resolution attempted had to raise no error. */
    public ActionAnswers resolutionAbortClean(ActionRef action) { return add(new ActionAnswerOracle.ResolutionAbort(action, true)); }
    /** The abort of the resolution is observed only. */
    public ActionAnswers resolutionAbortObserved(ActionRef action) { return add(new ActionAnswerOracle.ResolutionAbort(action, false)); }
    public ActionAnswers keyedDestinations(ActionRef action, List<Integer> partitions) { return add(new ActionAnswerOracle.KeyedDestinations(action, partitions)); }

    // ---- what an observation that polls or waits must have shown (#525, S21, fifth tranche) ---------------------------------------------------------------

    /** The record a poll must have returned. */
    public static ActionAnswerOracle.DeliveredRecord at(int partition, long offset, String value) { return new ActionAnswerOracle.DeliveredRecord(partition, offset, value); }
    /** The records of one partition from offset {@code from} (inclusive) to {@code to} (exclusive), valued by {@code value}. */
    public static List<ActionAnswerOracle.DeliveredRecord> run(int partition, int from, int to, java.util.function.IntFunction<String> value) {
        var records = new ArrayList<ActionAnswerOracle.DeliveredRecord>();
        for (int i = from; i < to; i++) records.add(at(partition, i, value.apply(i)));
        return records;
    }
    /** The records of one partition carrying these values from offset {@code from}. */
    public static List<ActionAnswerOracle.DeliveredRecord> run(int partition, int from, List<String> values) {
        var records = new ArrayList<ActionAnswerOracle.DeliveredRecord>();
        for (int i = 0; i < values.size(); i++) records.add(at(partition, from + i, values.get(i)));
        return records;
    }
    public ActionAnswers polled(ActionRef action, ActionAnswerOracle.Delivery delivery, ActionAnswerOracle.PollErrors errors) { return add(new ActionAnswerOracle.Polled(action, delivery, errors)); }
    /** The poll must have returned exactly these records, per partition in order, and raised no error. */
    public ActionAnswers delivered(ActionRef action, List<ActionAnswerOracle.DeliveredRecord> records) { return polled(action, new ActionAnswerOracle.Exact(records), ActionAnswerOracle.PollErrors.STRICT); }
    /** The poll must have returned exactly these records and may have raised errors within {@code errors}. */
    public ActionAnswers delivered(ActionRef action, List<ActionAnswerOracle.DeliveredRecord> records, ActionAnswerOracle.PollErrors errors) { return polled(action, new ActionAnswerOracle.Exact(records), errors); }
    /** The poll must have begun with these records, per partition, and raised no error; more records may follow. */
    public ActionAnswers deliveredPrefix(ActionRef action, List<ActionAnswerOracle.DeliveredRecord> records) { return polled(action, new ActionAnswerOracle.Prefix(records), ActionAnswerOracle.PollErrors.STRICT); }
    /** The poll must have returned exactly these positions (offsets per partition, in order) and raised no error. */
    public ActionAnswers deliveredPositions(ActionRef action, List<ActionAnswerOracle.DeliveredRecord> records) { return polled(action, new ActionAnswerOracle.Positions(records), ActionAnswerOracle.PollErrors.STRICT); }
    /** The poll must have returned exactly this set of values at contiguous offsets from zero of one partition, in any order, and raised no error. */
    public ActionAnswers deliveredUnordered(ActionRef action, List<ActionAnswerOracle.DeliveredRecord> records) { return polled(action, new ActionAnswerOracle.UnorderedValues(records), ActionAnswerOracle.PollErrors.STRICT); }
    /** The poll must have returned no record and ended in exactly this Kafka error. */
    public ActionAnswers pollError(ActionRef action, int error) { return polled(action, new ActionAnswerOracle.ErrorOnly(error), ActionAnswerOracle.PollErrors.STRICT); }
    /** The native poll must have returned no record; it recorded errors. */
    public ActionAnswers pollEmpty(ActionRef action) { return polled(action, new ActionAnswerOracle.Empty(), ActionAnswerOracle.PollErrors.ANY); }
    /** The native poll must have returned a record, and raised no error (it did not record them). */
    public ActionAnswers pollNonEmpty(ActionRef action) { return polled(action, new ActionAnswerOracle.NonEmpty(), ActionAnswerOracle.PollErrors.STRICT); }
    /** The native poll must have returned a record with this value; it recorded errors, any of which may have been raised. */
    public ActionAnswers pollContains(ActionRef action, String value) { return polled(action, new ActionAnswerOracle.Contains(value), ActionAnswerOracle.PollErrors.ANY); }
    /** The native poll is observed: a single call that states nothing of what it returned; it recorded errors. */
    public ActionAnswers pollUnrestricted(ActionRef action) { return polled(action, new ActionAnswerOracle.Unrestricted(), ActionAnswerOracle.PollErrors.ANY); }
    public static ActionAnswerOracle.TopicDelivered topicAt(String topic, int partition, long offset, String value) { return new ActionAnswerOracle.TopicDelivered(topic, partition, offset, value); }
    public ActionAnswers topicDelivery(ActionRef action, boolean tolerateErrors, ActionAnswerOracle.TopicDelivered... records) { return add(new ActionAnswerOracle.TopicDelivery(action, List.of(records), tolerateErrors)); }
    /** The member must have consumed exactly these values, in order, with no consumer error. */
    public ActionAnswers valuesExactly(ActionRef action, List<String> values) { return add(new ActionAnswerOracle.ValuesReceived(action, values, true)); }
    /** The member must have consumed at least these values. */
    public ActionAnswers valuesIncluding(ActionRef action, List<String> values) { return add(new ActionAnswerOracle.ValuesReceived(action, values, false)); }
    public static ActionAnswerOracle.RevokedPartition fixed(int partition) { return new ActionAnswerOracle.FixedPartition(partition); }
    public static ActionAnswerOracle.RevokedPartition bound(String name) { return new ActionAnswerOracle.BoundPartition(name); }
    /** The member must have seen exactly these revocation callbacks, in order, each listing these partitions. */
    public ActionAnswers revocations(ActionRef action, List<List<ActionAnswerOracle.RevokedPartition>> events) { return add(new ActionAnswerOracle.Revocations(action, events)); }
    public static ActionAnswerOracle.Share share(String actor, int count) { return new ActionAnswerOracle.Share(actor, count); }
    public ActionAnswers assignment(ActionRef action, List<ActionAnswerOracle.Share> shares, List<Integer> partitions) { return add(new ActionAnswerOracle.AssignmentShares(action, shares, partitions)); }
    public ActionAnswers externalValues(ActionRef action, List<String> values) { return add(new ActionAnswerOracle.ExternalValues(action, values)); }
    public ActionAnswers processedInput(ActionRef action, String input) { return add(new ActionAnswerOracle.ProcessedInput(action, input)); }

    /** The explicit statement that nothing is required of what this operation answered: it is performed and its receipt reported. */
    public ActionAnswers observed(ActionRef action) { return add(new ActionAnswerOracle.Observed(action)); }

    public boolean isEmpty() { return answers.isEmpty(); }

    /** The assertion that states the collected answers; empty when the plan has no operation that needs one. */
    public Optional<ActionAnswerOracle> oracle() { return answers.isEmpty() ? Optional.empty() : Optional.of(new ActionAnswerOracle(answers)); }

    /** {@code others}, then the statement of the collected answers, for a definition that lists its assertions at once. */
    public List<Assertion> with(Assertion... others) {
        var all = new ArrayList<Assertion>(List.of(others));
        oracle().ifPresent(all::add);
        return all;
    }
}
