// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;

/**
 * What the definition requires of the answer to each of its client operations, stated once and judged from the receipt the client reported for
 * the operation (#525, S21; algebra rules F1, F2 and R2). The request (an action of the plan) holds none of it and the receipt holds none of it:
 * the request is what the operation was asked to do, the receipt is what the performer observed, and an {@link Answer} is what the experiment
 * requires of that observation. A violated answer is {@code Failed}, and an answer whose receipt was not reported is missing evidence
 * ({@link AssertionEvidenceException}, never a pass). Admission (the action, the actor, the shape of a receipt) is checked before this judges.
 *
 * <p>Each kind of answer states one family's obligation over the receipt that family already reports, so a plan names no family's answer twice
 * and the engine keeps one assertion vocabulary for them.
 */
public record ActionAnswerOracle(List<Answer> answers) implements EvidenceAssertion, ActionReferences {

    /** The answer the experiment requires of one operation. */
    public sealed interface Answer permits ListOffset, EpochEndOffset, MemberError, OffsetCommit, OffsetFetch, CommitAttempt, ConsumerErrors,
            Throttle, TopicVerdicts, Metadata, ProduceAttempt, BatchProduce, AllAcknowledged, NoCompletion, OffsetStaged, PipelineQuiet, FeatureLevel, TimedProduce, StableOffset, ResolutionAbort, KeyedDestinations, Polled, TopicDelivery, ValuesReceived, Revocations, AssignmentShares, ExternalValues, ProcessedInput, Observed {
        ActionRef action();
    }

    /** Every callback of the sends the awaiting action drains must have been an acknowledgment with no error. */
    public record AllAcknowledged(ActionRef action) implements Answer {
        public AllAcknowledged { Objects.requireNonNull(action, "action"); }
    }

    /** No send of the actor may have completed (acknowledged or failed) during the observation interval: absence. */
    public record NoCompletion(ActionRef action) implements Answer {
        public NoCompletion { Objects.requireNonNull(action, "action"); }
    }

    /** Both requests that stage a consumed offset in a transaction (the enrolment and the offset commit) must have been answered without error. */
    public record OffsetStaged(ActionRef action) implements Answer {
        public OffsetStaged { Objects.requireNonNull(action, "action"); }
    }

    /** The quiet step of a Metadata pipeline must have reported that no response arrived during its interval: absence. */
    public record PipelineQuiet(ActionRef action) implements Answer {
        public PipelineQuiet { Objects.requireNonNull(action, "action"); }
    }

    /** The level the cluster must have finalized for the feature the action reads. */
    public record FeatureLevel(ActionRef action, int level) implements Answer {
        public FeatureLevel { Objects.requireNonNull(action, "action"); if (level < 0 || level > Short.MAX_VALUE) throw new IllegalArgumentException("invalid feature level"); }
    }

    /**
     * What an acknowledged native Produce must have shown about time: it took at least {@code minimumMillis}, less than {@code maximumExclusiveMillis} when stated
     * and, when {@code throttleMillis} is stated, the client observed that throttle.
     */
    public record TimedProduce(ActionRef action, int minimumMillis, OptionalInt maximumExclusiveMillis, OptionalInt throttleMillis) implements Answer {
        public TimedProduce {
            Objects.requireNonNull(action, "action");
            Objects.requireNonNull(maximumExclusiveMillis, "maximumExclusiveMillis");
            Objects.requireNonNull(throttleMillis, "throttleMillis");
            if (minimumMillis < 0 || maximumExclusiveMillis.isPresent() && maximumExclusiveMillis.getAsInt() <= minimumMillis || throttleMillis.isPresent() && throttleMillis.getAsInt() <= 0)
                throw new IllegalArgumentException("invalid timed Produce obligation");
        }
    }

    /** Whether the abort of a transaction resolution had to succeed: with {@code mustAbortCleanly} the abort the client attempted must have raised no error; without it the abort is observed only. */
    public record ResolutionAbort(ActionRef action, boolean mustAbortCleanly) implements Answer {
        public ResolutionAbort { Objects.requireNonNull(action, "action"); }
    }

    /** The partitions the acknowledged keyed records of a native Produce must have reached (at least these). */
    public record KeyedDestinations(ActionRef action, List<Integer> partitions) implements Answer {
        public KeyedDestinations {
            Objects.requireNonNull(action, "action");
            partitions = List.copyOf(partitions);
            if (partitions.size() > 256 || partitions.stream().anyMatch(p -> p < 0) || new HashSet<>(partitions).size() != partitions.size()) throw new IllegalArgumentException("invalid keyed destinations");
        }
    }

    /** The error and the offset a RequireStable offset fetch must have answered for the partition: an offset exactly when there is no error. */
    public record StableOffset(ActionRef action, int partitionError, OptionalLong offset) implements Answer {
        public StableOffset {
            Objects.requireNonNull(action, "action");
            Objects.requireNonNull(offset, "offset");
            if (partitionError != 0 && partitionError != 88 || (partitionError == 0) != offset.isPresent() || offset.orElse(0) < 0) throw new IllegalArgumentException("invalid stable offset obligation");
        }
    }

    /** The offset a native consumer's offset lookup must have answered. */
    public record ListOffset(ActionRef action, long offset) implements Answer {
        public ListOffset { Objects.requireNonNull(action, "action"); if (offset < 0) throw new IllegalArgumentException("invalid answered offset"); }
    }

    /** The end offset both the retained route and the direct route must have answered for the requested epoch. */
    public record EpochEndOffset(ActionRef action, long endOffset) implements Answer {
        public EpochEndOffset { Objects.requireNonNull(action, "action"); if (endOffset < 0) throw new IllegalArgumentException("invalid answered end offset"); }
    }

    /** The error a classic member request must have been answered with. */
    public record MemberError(ActionRef action, int error) implements Answer {
        public MemberError { Objects.requireNonNull(action, "action"); code(error); }
    }

    /** The error an exact memberless offset commit must have been answered with. */
    public record OffsetCommit(ActionRef action, int error) implements Answer {
        public OffsetCommit { Objects.requireNonNull(action, "action"); code(error); }
    }

    /** The error and the offset an exact memberless offset fetch must have been answered with. */
    public record OffsetFetch(ActionRef action, int error, long offset) implements Answer {
        public OffsetFetch {
            Objects.requireNonNull(action, "action");
            code(error);
            if (offset < -1) throw new IllegalArgumentException("invalid answered offset");
        }
    }

    /** What became of a transaction commit attempt: refused (with a particular Kafka error when stated) or succeeded. */
    public enum CommitResult { REFUSED, SUCCEEDED }

    /** What a commit attempt must have come to. {@code error} is a Kafka error code of a refusal; it is empty for any refusal and for a success. */
    public record CommitAttempt(ActionRef action, CommitResult result, OptionalInt error) implements Answer {
        public CommitAttempt {
            Objects.requireNonNull(action, "action");
            Objects.requireNonNull(result, "result");
            Objects.requireNonNull(error, "error");
            if (error.isPresent() && (result != CommitResult.REFUSED || error.getAsInt() <= 0 || error.getAsInt() > Short.MAX_VALUE)) throw new IllegalArgumentException("invalid commit refusal code");
        }
    }

    /**
     * The background consumer errors a native consumer must have observed by the time of the check: one carrying {@code error} (and no retry
     * when {@code nonRetriable}), or, when {@code error} is empty, none at all.
     */
    public record ConsumerErrors(ActionRef action, OptionalInt error, boolean nonRetriable) implements Answer {
        public ConsumerErrors {
            Objects.requireNonNull(action, "action");
            Objects.requireNonNull(error, "error");
            if (error.isPresent() && (error.getAsInt() < 1 || error.getAsInt() > Short.MAX_VALUE) || error.isEmpty() && nonRetriable) throw new IllegalArgumentException("invalid consumer error obligation");
        }
    }

    /** The throttle time (milliseconds) a response must have carried. An empty value states nothing: the field is observed, never judged. */
    public record Throttle(ActionRef action, OptionalInt millis) implements Answer {
        public Throttle {
            Objects.requireNonNull(action, "action");
            Objects.requireNonNull(millis, "millis");
            if (millis.isPresent() && millis.getAsInt() < 0) throw new IllegalArgumentException("invalid throttle obligation");
        }
    }

    /** The error one topic of an administration exchange must have been answered with and, for a configuration description, the value it described. */
    public record TopicVerdict(String topic, int error, Optional<String> configValue) {
        public TopicVerdict {
            Objects.requireNonNull(topic, "topic");
            Objects.requireNonNull(configValue, "configValue");
            if (topic.isBlank()) throw new IllegalArgumentException("blank administration topic");
            code(error);
        }
    }

    /** The verdict every topic of an administration exchange (CreateTopics or TopicAdmin) must have received: exactly these topics, each with its own. */
    public record TopicVerdicts(ActionRef action, List<TopicVerdict> verdicts) implements Answer {
        public TopicVerdicts {
            Objects.requireNonNull(action, "action");
            verdicts = List.copyOf(verdicts);
            if (verdicts.isEmpty() || verdicts.stream().map(TopicVerdict::topic).distinct().count() != verdicts.size()) throw new IllegalArgumentException("invalid administration verdicts");
        }
    }

    /** What one partition of an exact Metadata answer must show: its error, a leader when stated, and the replicas it must at least list. */
    public record MetadataPartition(int partition, int error, OptionalInt leader, List<Integer> requiredReplicas, List<Integer> requiredOfflineReplicas) {
        public MetadataPartition {
            Objects.requireNonNull(leader, "leader");
            requiredReplicas = List.copyOf(requiredReplicas);
            requiredOfflineReplicas = List.copyOf(requiredOfflineReplicas);
            if (partition < 0 || leader.isPresent() && leader.getAsInt() < -1 || !brokerIds(requiredReplicas) || !brokerIds(requiredOfflineReplicas)) throw new IllegalArgumentException("invalid Metadata partition obligation");
            code(error);
        }
    }

    /** What an exact Metadata answer must show: the topic's error, exactly these partitions, and none of these brokers. */
    public record Metadata(ActionRef action, int topicError, List<MetadataPartition> partitions, List<Integer> absentBrokers) implements Answer {
        public Metadata {
            Objects.requireNonNull(action, "action");
            code(topicError);
            partitions = List.copyOf(partitions);
            absentBrokers = List.copyOf(absentBrokers);
            if (partitions.size() > 256 || partitions.stream().map(MetadataPartition::partition).distinct().count() != partitions.size() || !brokerIds(absentBrokers)) throw new IllegalArgumentException("invalid Metadata obligation");
        }
    }

    /** The outcome class a native Produce attempt must have had. */
    public enum AttemptOutcome {
        /** Acknowledged; the callback was not the client's own failure. */ SUCCESS,
        /** Failed at the client by its own delivery bound, never answered by a broker. */ CLIENT_FAILURE,
        /** Failed by something other than the client's own bound. */ FAILURE,
        /** Failed with one of the stated Kafka error codes. */ ERROR_CODES,
        /** Either acknowledged or failed, but not by the client's own bound. */ EITHER
    }

    /** The outcome a native Produce attempt must have had; {@code errorCodes} are those a {@link AttemptOutcome#ERROR_CODES} failure may carry. */
    public record ProduceAttempt(ActionRef action, AttemptOutcome outcome, Set<Integer> errorCodes) implements Answer {
        public ProduceAttempt {
            Objects.requireNonNull(action, "action");
            Objects.requireNonNull(outcome, "outcome");
            errorCodes = Set.copyOf(errorCodes);
            if ((outcome == AttemptOutcome.ERROR_CODES) == errorCodes.isEmpty() || errorCodes.stream().anyMatch(e -> e <= 0 || e > Short.MAX_VALUE)) throw new IllegalArgumentException("invalid Produce attempt obligation");
        }
    }

    /** The error each entity of an exact batched Produce must have been answered with (any of the stated ones). */
    public record EntityErrors(TopicPartition entity, Set<Integer> errors) {
        public EntityErrors {
            Objects.requireNonNull(entity, "entity");
            errors = Set.copyOf(errors);
            if (errors.isEmpty() || errors.stream().anyMatch(e -> e < 0 || e > Short.MAX_VALUE)) throw new IllegalArgumentException("invalid Produce entity obligation");
        }
    }

    /** One record a poll must have returned: its partition, its offset and its value. */
    public record DeliveredRecord(int partition, long offset, String value) {
        public DeliveredRecord {
            Objects.requireNonNull(value, "value");
            if (partition < 0 || offset < 0) throw new IllegalArgumentException("invalid delivered record position");
        }
    }

    /** Which errors the polls of an observation may have raised: none, only the client's own data-loss notice, or any native error. */
    public enum PollErrors { STRICT, DATA_LOSS_ONLY, ANY }

    /** What a poll must have returned. */
    public sealed interface Delivery permits Exact, Prefix, Positions, UnorderedValues, ErrorOnly, Empty, NonEmpty, Contains, Unrestricted {}

    private static List<DeliveredRecord> increasing(List<DeliveredRecord> records) {
        records = List.copyOf(records);
        var previous = new java.util.HashMap<Integer, Long>();
        for (var r : records) {
            var p = previous.put(r.partition(), r.offset());
            if (p != null && p >= r.offset()) throw new IllegalArgumentException("delivered offsets must increase per partition");
        }
        return records;
    }

    /** Exactly these records, per partition in order, and no others. */
    public record Exact(List<DeliveredRecord> records) implements Delivery {
        public Exact { records = increasing(records); if (records.isEmpty() || records.size() > 4096) throw new IllegalArgumentException("a poll that must return records names them"); }
    }

    /** These records first, per partition, and any records after them (a consumer that is not asked to stop at the last of them). */
    public record Prefix(List<DeliveredRecord> records) implements Delivery {
        public Prefix { records = increasing(records); if (records.isEmpty() || records.size() > 4096) throw new IllegalArgumentException("a poll that must return records names them"); }
    }

    /** Exactly these positions, per partition in order; the values are not stated. */
    public record Positions(List<DeliveredRecord> records) implements Delivery {
        public Positions {
            records = increasing(records);
            if (records.isEmpty() || records.size() > 4096 || records.stream().anyMatch(r -> !r.value().isEmpty())) throw new IllegalArgumentException("positions are stated without values");
        }
    }

    /** Exactly this set of values at these contiguous offsets from zero on one partition, in any order. */
    public record UnorderedValues(List<DeliveredRecord> records) implements Delivery {
        public UnorderedValues {
            records = increasing(records);
            if (records.isEmpty() || records.size() > 4096 || records.stream().map(DeliveredRecord::partition).distinct().count() != 1
                    || records.stream().map(DeliveredRecord::value).distinct().count() != records.size()) throw new IllegalArgumentException("unordered values are one distinct set on one partition");
            for (int i = 0; i < records.size(); i++) if (records.get(i).offset() != i) throw new IllegalArgumentException("unordered values are contiguous from offset zero");
        }
    }

    /** No record, and every error the polls raised carries this Kafka code (and there was at least one). */
    public record ErrorOnly(int error) implements Delivery {
        public ErrorOnly { if (error < 1 || error > Short.MAX_VALUE) throw new IllegalArgumentException("invalid poll error code"); }
    }

    /** No record at all. */
    public record Empty() implements Delivery {}

    /** At least one record. */
    public record NonEmpty() implements Delivery {}

    /** A record with this value among those returned. */
    public record Contains(String value) implements Delivery {
        public Contains { if (Objects.requireNonNull(value, "value").isEmpty()) throw new IllegalArgumentException("a poll that must contain a value names it"); }
    }

    /** No requirement on the records (the errors are still judged). */
    public record Unrestricted() implements Delivery {}

    /**
     * What a native poll must have returned and which errors its polls may have raised. The request holds neither: it only says when the poll stops and
     * whether it records the errors it meets.
     */
    public record Polled(ActionRef action, Delivery delivery, PollErrors errors) implements Answer {
        public Polled {
            Objects.requireNonNull(action, "action");
            Objects.requireNonNull(delivery, "delivery");
            Objects.requireNonNull(errors, "errors");
            if (delivery instanceof ErrorOnly && errors != PollErrors.STRICT) throw new IllegalArgumentException("a poll that must end in one error states that error and no policy");
        }
    }

    /** One record of a topic a subscription poll must have returned. */
    public record TopicDelivered(String topic, int partition, long offset, String value) {
        public TopicDelivered {
            Objects.requireNonNull(value, "value");
            if (Objects.requireNonNull(topic, "topic").isBlank() || partition < 0 || offset < 0) throw new IllegalArgumentException("invalid topic record position");
        }
    }

    /** Exactly these records, per topic and partition in order, and no others; the polls may have raised errors only when {@code tolerateErrors}. */
    public record TopicDelivery(ActionRef action, List<TopicDelivered> records, boolean tolerateErrors) implements Answer {
        public TopicDelivery {
            Objects.requireNonNull(action, "action");
            records = List.copyOf(records);
            if (records.isEmpty() || records.size() > 4096) throw new IllegalArgumentException("invalid topic poll size");
            var previous = new java.util.HashMap<TopicPartition, Long>();
            for (var r : records) {
                var offset = previous.put(new TopicPartition(r.topic(), r.partition()), r.offset());
                if (offset != null && offset >= r.offset()) throw new IllegalArgumentException("topic poll offsets must increase per partition");
            }
        }
    }

    /**
     * The values a group member must have consumed by the time of the observation: exactly {@code values}, in order and with no error, or, when not
     * {@code exact}, at least these (in any order, with other values and errors permitted).
     */
    public record ValuesReceived(ActionRef action, List<String> values, boolean exact) implements Answer {
        public ValuesReceived {
            Objects.requireNonNull(action, "action");
            values = List.copyOf(values);
            if (values.isEmpty() || values.size() > 4096 || values.stream().anyMatch(Objects::isNull)) throw new IllegalArgumentException("invalid consumed values");
        }
    }

    /** A partition a revocation callback must have listed: a fixed one, or the one a plan's partition binding named. */
    public sealed interface RevokedPartition permits FixedPartition, BoundPartition {}

    public record FixedPartition(int partition) implements RevokedPartition {
        public FixedPartition { if (partition < 0) throw new IllegalArgumentException("negative partition"); }
    }

    public record BoundPartition(String name) implements RevokedPartition {
        public BoundPartition { if (Objects.requireNonNull(name, "name").isBlank()) throw new IllegalArgumentException("blank partition binding"); }
    }

    /** The revocation callbacks a member must have seen, in observation order (empty callbacks are not callbacks), each as the partitions it listed. */
    public record Revocations(ActionRef action, List<List<RevokedPartition>> events) implements Answer {
        public Revocations {
            Objects.requireNonNull(action, "action");
            events = events.stream().map(e -> { var copy = List.copyOf(e); if (copy.isEmpty()) throw new IllegalArgumentException("a revocation callback lists partitions"); return copy; }).toList();
        }
    }

    /** How many partitions one member must hold. */
    public record Share(String actor, int count) {
        public Share { if (Objects.requireNonNull(actor, "actor").isBlank() || count < 1 || count > 256) throw new IllegalArgumentException("invalid assignment share"); }
    }

    /** The ownership the group must have reached: each member holds exactly its share, and together they hold exactly these partitions, with none held twice. */
    public record AssignmentShares(ActionRef action, List<Share> shares, List<Integer> partitions) implements Answer {
        public AssignmentShares {
            Objects.requireNonNull(action, "action");
            shares = List.copyOf(shares);
            partitions = List.copyOf(partitions);
            if (shares.isEmpty() || shares.stream().map(Share::actor).distinct().count() != shares.size() || partitions.stream().anyMatch(p -> p < 0)
                    || new HashSet<>(partitions).size() != partitions.size() || shares.stream().mapToInt(Share::count).sum() != partitions.size())
                throw new IllegalArgumentException("invalid assignment ownership");
        }
    }

    /** The values an external consumer must have read, exactly and in order (none for a producer). */
    public record ExternalValues(ActionRef action, List<String> values) implements Answer {
        public ExternalValues {
            Objects.requireNonNull(action, "action");
            values = List.copyOf(values);
            if (values.size() > 256 || values.stream().anyMatch(v -> !v.matches("[A-Za-z0-9_.:-]{1,256}"))) throw new IllegalArgumentException("external text records are bounded single tokens");
        }
    }

    /**
     * The value of the record a group member must have consumed inside its transaction, or that a recovery which reprocesses the input (a recovery that
     * names no record of its own) must have consumed when it did reprocess it: a validly attributed receipt for another record is a failed claim.
     */
    public record ProcessedInput(ActionRef action, String input) implements Answer {
        public ProcessedInput { Objects.requireNonNull(action, "action"); Objects.requireNonNull(input, "input"); }
    }

    /**
     * The explicit statement that the experiment requires nothing of what an operation observed: it must be performed and its receipt reported, and whatever
     * it answered is accepted. It is the only way to leave an operation unrestricted (omitting the statement is refused, so an omission can never replace an
     * intended expectation), and it states no verdict of its own: that the receipt exists is a requirement of the completion.
     */
    public record Observed(ActionRef action) implements Answer {
        public Observed { Objects.requireNonNull(action, "action"); }
    }

    /** The per-entity errors an exact batched Produce must have been answered with: exactly these entities. */
    public record BatchProduce(ActionRef action, List<EntityErrors> entities) implements Answer {
        public BatchProduce {
            Objects.requireNonNull(action, "action");
            entities = List.copyOf(entities);
            if (entities.isEmpty() || entities.size() > 64 || entities.stream().map(EntityErrors::entity).distinct().count() != entities.size()) throw new IllegalArgumentException("invalid batched Produce obligation");
        }
    }

    private static void code(int error) {
        if (error < 0 || error > Short.MAX_VALUE) throw new IllegalArgumentException("invalid Kafka error code");
    }

    private static boolean brokerIds(List<Integer> ids) {
        return ids.size() <= 256 && ids.stream().allMatch(i -> i >= 0) && new HashSet<>(ids).size() == ids.size();
    }

    public ActionAnswerOracle {
        answers = List.copyOf(answers);
        if (answers.isEmpty() || answers.stream().map(Answer::action).distinct().count() != answers.size()) throw new IllegalArgumentException("invalid action answer obligations");
    }

    @Override public List<ActionRef> references() { return answers.stream().map(Answer::action).toList(); }

    @Override public String name() { return "required action answers"; }

    @Override public boolean requiresWorkload() { return true; }

    @Override public List<WitnessRequirement> witnesses() { return List.of(); }

    @Override
    public AssertionResult evaluate(Evidence evidence) {
        for (var answer : answers) {
            var violation = violation(evidence, answer);
            if (violation != null) return AssertionResult.fail(name(), "action " + answer.action() + ": " + violation);
        }
        return AssertionResult.pass(name());
    }

    private static AssertionEvidenceException missing(Answer answer, String what) {
        return new AssertionEvidenceException("the workload did not report the " + what + " of action " + answer.action());
    }

    /** The violation of {@code answer} by what was reported, or null when it holds. */
    private static String violation(Evidence evidence, Answer answer) {
        var id = answer.action().id();
        if (answer instanceof Observed) return null;
        if (answer instanceof ListOffset a) {
            var seen = evidence.workload(NativeConsumerReport.class).receipts().stream().filter(r -> r.action().equals(id) && r instanceof NativeConsumerReport.ListOffset)
                    .map(NativeConsumerReport.ListOffset.class::cast).findFirst().orElseThrow(() -> missing(answer, "offset lookup"));
            return seen.offset() == a.offset() ? null : "the native offset lookup answered " + seen.offset() + ", not the required " + a.offset();
        }
        if (answer instanceof EpochEndOffset a) {
            var seen = evidence.workload(LeaderEpochReport.class).queries().stream().filter(q -> q.action().equals(id)).findFirst().orElseThrow(() -> missing(answer, "epoch end offset"));
            var required = new LeaderEpochReport.Result(0, seen.requestedEpoch(), a.endOffset());
            if (!seen.selected().equals(required)) return "the retained route answered " + seen.selected() + ", not the required " + required;
            if (!seen.direct().equals(required)) return "the direct route answered " + seen.direct() + ", not the required " + required;
            return null;
        }
        if (answer instanceof MemberError a) {
            var seen = evidence.workload(OutstandingRequestReport.class).members().stream().filter(m -> m.action().equals(id)).findFirst().orElseThrow(() -> missing(answer, "member answer"));
            return seen.error() == a.error() ? null : "the member request was answered error " + seen.error() + ", not the required " + a.error();
        }
        if (answer instanceof OffsetCommit a) {
            var seen = evidence.workload(OffsetDepartureReport.class).receipts().stream().filter(r -> r.action().equals(id)).findFirst().orElseThrow(() -> missing(answer, "offset commit answer"));
            return seen.error().equals(OptionalInt.of(a.error())) ? null : "the offset commit was answered " + describe(seen.error()) + ", not the required error " + a.error();
        }
        if (answer instanceof OffsetFetch a) {
            var seen = evidence.workload(OffsetDepartureReport.class).receipts().stream().filter(r -> r.action().equals(id)).findFirst().orElseThrow(() -> missing(answer, "offset fetch answer"));
            if (!seen.error().equals(OptionalInt.of(a.error()))) return "the offset fetch was answered " + describe(seen.error()) + ", not the required error " + a.error();
            return seen.offset().equals(OptionalLong.of(a.offset())) ? null : "the offset fetch answered offset " + (seen.offset().isPresent() ? seen.offset().getAsLong() : "none") + ", not the required " + a.offset();
        }
        if (answer instanceof CommitAttempt a) {
            var seen = evidence.workload(ProducerOutcomeReport.class).receipts().stream().filter(r -> r.action().equals(id) && r instanceof ProducerOutcomeReport.CommitAttempt)
                    .map(ProducerOutcomeReport.CommitAttempt.class::cast).findFirst().orElseThrow(() -> missing(answer, "commit attempt"));
            if (a.result() == CommitResult.SUCCEEDED) return seen.succeeded() ? null : "the commit was refused (" + seen.error() + "), where it was required to succeed";
            if (seen.succeeded()) return "the commit succeeded, where it was required to be refused";
            return a.error().isEmpty() || a.error().equals(seen.kafkaCode()) ? null
                    : "the commit was refused with " + describe(seen.kafkaCode()) + ", not the required error " + a.error().getAsInt();
        }
        if (answer instanceof ConsumerErrors a) {
            var seen = evidence.workload(NativeConsumerReport.class).receipts().stream().filter(r -> r.action().equals(id) && r instanceof NativeConsumerReport.Errors)
                    .map(NativeConsumerReport.Errors.class::cast).findFirst().orElseThrow(() -> missing(answer, "consumer errors"));
            if (a.error().isEmpty()) return seen.errors().isEmpty() ? null : "the consumer reported " + seen.errors().size() + " background error(s), where none was required";
            boolean held = seen.errors().stream().anyMatch(e -> e.kafkaCode().equals(a.error()) && (!a.nonRetriable() || !e.retriable().orElse(true)));
            return held ? null : "no " + (a.nonRetriable() ? "non-retriable " : "") + "consumer error " + a.error().getAsInt() + " was observed among " + seen.errors().size() + " error(s)";
        }
        if (answer instanceof Throttle a) {
            var seen = evidence.workload(ProtocolExchangeReport.class).receipts().stream().filter(r -> r.action().equals(id) && r instanceof ProtocolExchangeReport.Throttle)
                    .map(ProtocolExchangeReport.Throttle.class::cast).findFirst().orElseThrow(() -> missing(answer, "throttle observation"));
            return a.millis().isEmpty() || a.millis().getAsInt() == seen.millis() ? null : "the response carried throttle " + seen.millis() + " ms, not the required " + a.millis().getAsInt();
        }
        if (answer instanceof TopicVerdicts a) {
            var seen = evidence.workload(ProtocolExchangeReport.class).receipts().stream().filter(r -> r.action().equals(id) && r instanceof ProtocolExchangeReport.Admin)
                    .map(ProtocolExchangeReport.Admin.class::cast).findFirst().orElseThrow(() -> missing(answer, "administration verdicts"));
            var stated = new ArrayList<>(a.verdicts());
            for (var verdict : seen.verdicts()) {
                var required = stated.stream().filter(v -> v.topic().equals(verdict.topic())).findFirst().orElse(null);
                if (required == null) return "the exchange answered for topic " + verdict.topic() + ", which the definition does not state";
                stated.remove(required);
                if (verdict.error() != required.error()) return "topic " + verdict.topic() + " was answered error " + verdict.error() + ", not the required " + required.error();
                if (!verdict.configValue().equals(required.configValue()))
                    return "topic " + verdict.topic() + " described configuration " + verdict.configValue().orElse("none") + ", not the required " + required.configValue().orElse("none");
            }
            return stated.isEmpty() ? null : "no verdict was reported for topic " + stated.get(0).topic();
        }
        if (answer instanceof Metadata a) {
            var seen = evidence.workload(ProtocolExchangeReport.class).receipts().stream().filter(r -> r.action().equals(id) && r instanceof ProtocolExchangeReport.Metadata)
                    .map(ProtocolExchangeReport.Metadata.class::cast).findFirst().orElseThrow(() -> missing(answer, "Metadata answer"));
            if (seen.error() != a.topicError()) return "the topic was answered error " + seen.error() + ", not the required " + a.topicError();
            if (seen.partitions().size() != a.partitions().size()) return "the answer listed " + seen.partitions().size() + " partition(s), not the required " + a.partitions().size();
            var remaining = new ArrayList<>(a.partitions());
            for (var p : seen.partitions()) {
                var required = remaining.stream().filter(r -> r.partition() == p.partition()).findFirst().orElse(null);
                if (required == null) return "the answer listed partition " + p.partition() + ", which the definition does not state";
                remaining.remove(required);
                if (p.error() != required.error()) return "partition " + p.partition() + " was answered error " + p.error() + ", not the required " + required.error();
                if (required.leader().isPresent() && required.leader().getAsInt() != p.leader()) return "partition " + p.partition() + " named leader " + p.leader() + ", not the required " + required.leader().getAsInt();
                if (!p.replicas().containsAll(required.requiredReplicas())) return "partition " + p.partition() + " listed replicas " + p.replicas() + ", without the required " + required.requiredReplicas();
                if (!p.offlineReplicas().containsAll(required.requiredOfflineReplicas())) return "partition " + p.partition() + " listed offline replicas " + p.offlineReplicas() + ", without the required " + required.requiredOfflineReplicas();
            }
            for (var absent : a.absentBrokers()) if (seen.brokers().contains(absent)) return "the answer still listed broker " + absent + ", which was required to be absent";
            return null;
        }
        if (answer instanceof ProduceAttempt a) {
            var seen = evidence.workload(ProducerOutcomeReport.class).receipts().stream().filter(r -> r.action().equals(id) && r instanceof ProducerOutcomeReport.Attempt)
                    .map(ProducerOutcomeReport.Attempt.class::cast).findFirst().orElseThrow(() -> missing(answer, "Produce attempt"));
            boolean held = switch (a.outcome()) {
                case SUCCESS -> seen.succeeded() && !seen.nativeCallback();
                case CLIENT_FAILURE -> !seen.succeeded() && seen.nativeCallback();
                case FAILURE -> !seen.succeeded() && !seen.nativeCallback();
                case EITHER -> !seen.nativeCallback();
                case ERROR_CODES -> !seen.succeeded() && !seen.nativeCallback() && seen.kafkaCode().isPresent() && a.errorCodes().contains(seen.kafkaCode().getAsInt());
            };
            return held ? null : "the Produce attempt " + (seen.succeeded() ? "was acknowledged" : "failed (" + seen.error() + ", " + describe(seen.kafkaCode()) + ")") + ", which is not the required " + a.outcome()
                    + (a.outcome() == AttemptOutcome.ERROR_CODES ? " " + new java.util.TreeSet<>(a.errorCodes()) : "");
        }
        if (answer instanceof AllAcknowledged) {
            var seen = evidence.workload(ControlLaneReport.class).receipts().stream().filter(r -> r.action().equals(id) && r instanceof ControlLaneReport.Acknowledged)
                    .map(ControlLaneReport.Acknowledged.class::cast).findFirst().orElseThrow(() -> missing(answer, "acknowledgments"));
            for (var callback : seen.callbacks()) if (!callback.error().isEmpty()) return "the send of " + callback.value() + " to partition " + callback.partition() + " failed (" + callback.error() + "), where an acknowledgment was required";
            return null;
        }
        if (answer instanceof NoCompletion) {
            var seen = evidence.workload(ControlLaneReport.class).receipts().stream().filter(r -> r.action().equals(id) && r instanceof ControlLaneReport.Quiet)
                    .map(ControlLaneReport.Quiet.class::cast).findFirst().orElseThrow(() -> missing(answer, "quiet interval"));
            return seen.completions() == 0 ? null : seen.completions() + " send(s) completed during the interval, where none was required to";
        }
        if (answer instanceof OffsetStaged) {
            var seen = evidence.workload(ProducerOutcomeReport.class).receipts().stream().filter(r -> r.action().equals(id) && r instanceof ProducerOutcomeReport.StagedOffset)
                    .map(ProducerOutcomeReport.StagedOffset.class::cast).findFirst().orElseThrow(() -> missing(answer, "staged offset"));
            if (seen.addOffsetsError() != 0) return "the enrolment was answered error " + seen.addOffsetsError() + ", where success was required";
            return seen.txnOffsetCommitError() == 0 ? null : "the staged offset commit was answered error " + seen.txnOffsetCommitError() + ", where success was required";
        }
        if (answer instanceof PipelineQuiet) {
            var seen = evidence.workload(ProtocolExchangeReport.class).receipts().stream().filter(r -> r.action().equals(id) && r instanceof ProtocolExchangeReport.Pipeline)
                    .map(ProtocolExchangeReport.Pipeline.class::cast).findFirst().orElseThrow(() -> missing(answer, "pipeline quiet interval"));
            return seen.quiet().orElse(false) ? null : "a response arrived during the quiet interval, where none was required to";
        }
        if (answer instanceof FeatureLevel a) {
            var seen = evidence.workload(ControlLaneReport.class).receipts().stream().filter(r -> r.action().equals(id) && r instanceof ControlLaneReport.Feature)
                    .map(ControlLaneReport.Feature.class::cast).findFirst().orElseThrow(() -> missing(answer, "finalized feature level"));
            return seen.level() == a.level() ? null : "feature " + seen.name() + " was finalized at level " + seen.level() + ", not the required " + a.level();
        }
        if (answer instanceof TimedProduce a) {
            var seen = evidence.workload(ProtocolExchangeReport.class).receipts().stream().filter(r -> r.action().equals(id) && r instanceof ProtocolExchangeReport.TimedProduce)
                    .map(ProtocolExchangeReport.TimedProduce.class::cast).findFirst().orElseThrow(() -> missing(answer, "timed Produce"));
            if (seen.elapsedNanos() < a.minimumMillis() * 1_000_000L) return "the acknowledgment took " + seen.elapsedNanos() / 1_000_000L + " ms, less than the required " + a.minimumMillis();
            if (a.maximumExclusiveMillis().isPresent() && seen.elapsedNanos() >= a.maximumExclusiveMillis().getAsInt() * 1_000_000L)
                return "the acknowledgment took " + seen.elapsedNanos() / 1_000_000L + " ms, not less than " + a.maximumExclusiveMillis().getAsInt();
            if (a.throttleMillis().isPresent() && !seen.observedThrottles().contains(a.throttleMillis().getAsInt()))
                return "the client observed throttles " + seen.observedThrottles() + ", without the required " + a.throttleMillis().getAsInt();
            return null;
        }
        if (answer instanceof StableOffset a) {
            var seen = evidence.workload(ProducerOutcomeReport.class).receipts().stream().filter(r -> r.action().equals(id) && r instanceof ProducerOutcomeReport.StableOffset)
                    .map(ProducerOutcomeReport.StableOffset.class::cast).findFirst().orElseThrow(() -> missing(answer, "stable offset"));
            if (seen.topError() != 0) return "the offset fetch was answered top-level error " + seen.topError() + ", where success was required";
            if (seen.partitionError() != a.partitionError()) return "the partition was answered error " + seen.partitionError() + ", not the required " + a.partitionError();
            return seen.offset().equals(a.offset()) ? null : "the partition answered offset " + (seen.offset().isPresent() ? seen.offset().getAsLong() : "none") + ", not the required " + (a.offset().isPresent() ? a.offset().getAsLong() : "none");
        }
        if (answer instanceof ResolutionAbort a) {
            var seen = evidence.workload(TransactionResolutionReport.class).resolutions().stream().filter(r -> r.action().equals(id)).findFirst().orElseThrow(() -> missing(answer, "transaction resolution"));
            return !a.mustAbortCleanly() || seen.abortError().isEmpty() ? null : "the abort of the resolution failed (" + seen.abortError() + "), where a clean abort was required";
        }
        if (answer instanceof KeyedDestinations a) {
            var seen = evidence.workload(KeyedBatchReport.class).receipts().stream().filter(r -> r.action().equals(id)).findFirst().orElseThrow(() -> missing(answer, "keyed Produce"));
            var reached = new HashSet<Integer>();
            for (var r : seen.records()) reached.add(r.partition());
            for (var p : a.partitions()) if (!reached.contains(p)) return "the acknowledged keyed records never reached partition " + p + " (reached " + new java.util.TreeSet<>(reached) + ")";
            return null;
        }
        if (answer instanceof Polled a) {
            var seen = evidence.workload(NativeConsumerReport.class).receipts().stream().filter(r -> r.action().equals(id) && r instanceof NativeConsumerReport.Poll)
                    .map(NativeConsumerReport.Poll.class::cast).findFirst().orElseThrow(() -> missing(answer, "poll"));
            return pollViolation(a, seen);
        }
        if (answer instanceof TopicDelivery a) {
            var seen = evidence.workload(NativeConsumerReport.class).receipts().stream().filter(r -> r.action().equals(id) && r instanceof NativeConsumerReport.TopicPoll)
                    .map(NativeConsumerReport.TopicPoll.class::cast).findFirst().orElseThrow(() -> missing(answer, "subscription poll"));
            if (!a.tolerateErrors() && !seen.errors().isEmpty()) return "the poll raised " + seen.errors().size() + " error(s), where none was permitted";
            var want = new java.util.LinkedHashMap<TopicPartition, List<NativeConsumerReport.TopicRecord>>();
            for (var r : a.records()) want.computeIfAbsent(new TopicPartition(r.topic(), r.partition()), k -> new ArrayList<>()).add(new NativeConsumerReport.TopicRecord(r.topic(), r.partition(), r.offset(), r.value()));
            var got = new java.util.LinkedHashMap<TopicPartition, List<NativeConsumerReport.TopicRecord>>();
            for (var r : seen.records()) got.computeIfAbsent(new TopicPartition(r.topic(), r.partition()), k -> new ArrayList<>()).add(r);
            if (seen.records().size() != a.records().size() || !want.equals(got)) return "the poll returned " + seen.records().size() + " record(s) that differ from the required " + a.records().size() + " (per topic and partition, in order)";
            return null;
        }
        if (answer instanceof ValuesReceived a) {
            var seen = evidence.workload(ControlLaneReport.class).receipts().stream().filter(r -> r.action().equals(id) && r instanceof ControlLaneReport.Values)
                    .map(ControlLaneReport.Values.class::cast).findFirst().orElseThrow(() -> missing(answer, "consumed values"));
            if (a.exact()) {
                if (!seen.values().equals(a.values())) return "the member consumed " + seen.values() + ", not exactly the required " + a.values();
                return seen.errors().isEmpty() ? null : "the member reported consumer error(s) " + seen.errors() + ", where none was permitted";
            }
            return seen.values().containsAll(a.values()) ? null : "the member consumed " + seen.values() + ", without all of the required " + a.values();
        }
        if (answer instanceof Revocations a) {
            var receipts = evidence.workload(ControlLaneReport.class).receipts();
            var seen = receipts.stream().filter(r -> r.action().equals(id) && r instanceof ControlLaneReport.Revocations)
                    .map(ControlLaneReport.Revocations.class::cast).findFirst().orElseThrow(() -> missing(answer, "revocation callbacks"));
            var required = new ArrayList<List<Integer>>();
            for (var event : a.events()) {
                var resolved = new ArrayList<Integer>();
                for (var p : event) {
                    if (p instanceof FixedPartition f) resolved.add(f.partition());
                    else {
                        var bound = receipts.stream().filter(r -> r instanceof ControlLaneReport.PartitionBinding b && b.name().equals(((BoundPartition) p).name()))
                                .map(ControlLaneReport.PartitionBinding.class::cast).findFirst().orElseThrow(() -> missing(answer, "binding of partition " + ((BoundPartition) p).name()));
                        resolved.add(bound.owned().get(0));
                    }
                }
                required.add(resolved.stream().sorted().toList());
            }
            return required.equals(seen.events()) ? null : "the revocation callbacks were " + seen.events() + ", not the required " + required;
        }
        if (answer instanceof AssignmentShares a) {
            var seen = evidence.workload(ControlLaneReport.class).receipts().stream().filter(r -> r.action().equals(id) && r instanceof ControlLaneReport.Assignment)
                    .map(ControlLaneReport.Assignment.class::cast).findFirst().orElseThrow(() -> missing(answer, "assignment"));
            var expected = new java.util.HashMap<String, Integer>();
            for (var share : a.shares()) expected.put(share.actor(), share.count());
            var held = new HashSet<Integer>();
            for (var member : seen.members()) {
                var count = expected.remove(member.actor());
                if (count == null) return "member " + member.actor() + " held partitions, but the definition states no share for it";
                if (count != member.partitions().size()) return "member " + member.actor() + " held " + member.partitions().size() + " partition(s), not the required " + count;
                for (var p : member.partitions()) if (!held.add(p)) return "partition " + p + " was held by more than one member";
            }
            if (!expected.isEmpty()) return "no assignment was reported for member(s) " + new java.util.TreeSet<>(expected.keySet());
            return held.equals(new HashSet<>(a.partitions())) ? null : "the members held partitions " + new java.util.TreeSet<>(held) + ", not exactly the required " + new java.util.TreeSet<>(a.partitions());
        }
        if (answer instanceof ExternalValues a) {
            var seen = evidence.workload(ExternalNativeReport.class).receipts().stream().filter(r -> r.action().equals(id)).findFirst().orElseThrow(() -> missing(answer, "external readback"));
            return seen.values().equals(a.values()) ? null : "the external client read " + seen.values() + ", not exactly the required " + a.values();
        }
        var recoveries = evidence.reported(TransactionResolutionReport.class).map(TransactionResolutionReport::recoveries).orElse(List.of());
        if (answer instanceof ProcessedInput a && recoveries.stream().anyMatch(r -> r.action().equals(id))) {
            // a recovery that reprocessed the input: the record it consumed is the claim, a recovery that was skipped (the prior transaction committed) consumed none
            var recovered = recoveries.stream().filter(r -> r.action().equals(id)).findFirst().orElseThrow();
            return recovered.skipped() || recovered.consumed().filter(a.input()::equals).isPresent() ? null : "the recovery consumed " + recovered.consumed().map(v -> "\"" + v + "\"").orElse("nothing") + ", not the required \"" + a.input() + "\"";
        }
        if (answer instanceof ProcessedInput a) {
            var seen = evidence.workload(ControlLaneReport.class).receipts().stream().filter(r -> r.action().equals(id) && r instanceof ControlLaneReport.Processed)
                    .map(ControlLaneReport.Processed.class::cast).findFirst().orElseThrow(() -> missing(answer, "processed record"));
            return seen.input().equals(a.input()) ? null : "the member consumed " + seen.input() + ", not the required " + a.input();
        }
        var a = (BatchProduce) answer;
        var seen = evidence.workload(BatchProduceReport.class).receipts().stream().filter(r -> r.action().equals(id)).findFirst().orElseThrow(() -> missing(answer, "batched Produce answer"));
        if (seen.errors().size() != a.entities().size()) return "the answer carried " + seen.errors().size() + " entity error(s), not the required " + a.entities().size();
        for (var entity : a.entities()) {
            var got = seen.errors().get(entity.entity());
            if (got == null) return "the answer carried no error for " + entity.entity();
            if (!entity.errors().contains(got)) return "entity " + entity.entity() + " was answered error " + got + ", not one of the required " + new java.util.TreeSet<>(entity.errors());
        }
        return null;
    }

    /** Whether the errors a poll raised are within the policy: none, only the client's data-loss notice (code -2), or any native error. */
    public static boolean allowedErrors(PollErrors policy, List<String> errors, List<Integer> codes) {
        return errors.size() <= 4096 && errors.size() == codes.size() && errors.stream().noneMatch(String::isBlank) && switch (policy) {
            case STRICT -> errors.isEmpty();
            case DATA_LOSS_ONLY -> codes.stream().allMatch(c -> c == -2);
            case ANY -> codes.stream().allMatch(c -> c == -2 || c == -1 || c > 0 && c <= Short.MAX_VALUE);
        };
    }

    private static java.util.Map<Integer, List<NativeConsumerReport.Record>> byPartition(List<NativeConsumerReport.Record> records) {
        var grouped = new java.util.TreeMap<Integer, List<NativeConsumerReport.Record>>();
        for (var r : records) grouped.computeIfAbsent(r.partition(), k -> new ArrayList<>()).add(r);
        return grouped;
    }

    private static List<NativeConsumerReport.Record> asRecords(List<DeliveredRecord> records) {
        return records.stream().map(r -> new NativeConsumerReport.Record(r.partition(), r.offset(), r.value())).toList();
    }

    /** The violation of a poll statement by the poll receipt, or null. */
    private static String pollViolation(Polled a, NativeConsumerReport.Poll seen) {
        var delivery = a.delivery();
        if (delivery instanceof ErrorOnly e) {
            boolean held = seen.records().isEmpty() && !seen.errors().isEmpty() && seen.kafkaCodes().size() == seen.errors().size() && seen.kafkaCodes().stream().allMatch(c -> c == e.error());
            return held ? null : "the poll was required to end in Kafka error " + e.error() + " with no records, and observed errors " + seen.errors() + " with codes " + seen.kafkaCodes() + " and " + seen.records().size() + " record(s)";
        }
        if (!allowedErrors(a.errors(), seen.errors(), seen.kafkaCodes())) return "the poll raised errors " + seen.errors() + " (codes " + seen.kafkaCodes() + "), which the required policy " + a.errors() + " does not permit";
        if (delivery instanceof Unrestricted) return null;
        if (delivery instanceof Empty) return seen.records().isEmpty() ? null : "the poll returned " + seen.records().size() + " record(s), where none was required";
        if (delivery instanceof NonEmpty) return seen.records().isEmpty() ? "the poll returned no record, where one was required" : null;
        if (delivery instanceof Contains c) return seen.records().stream().anyMatch(r -> r.value().equals(c.value())) ? null : "the poll did not return a record with the required value " + c.value();
        var required = delivery instanceof Exact x ? x.records() : delivery instanceof Prefix x ? x.records() : delivery instanceof Positions x ? x.records() : ((UnorderedValues) delivery).records();
        boolean prefix = delivery instanceof Prefix;
        if (!prefix && seen.records().size() != required.size()) return "the poll returned " + seen.records().size() + " record(s), not the required " + required.size();
        var want = byPartition(asRecords(required));
        var got = byPartition(seen.records());
        if (!want.keySet().equals(got.keySet())) return "the poll returned records of partitions " + got.keySet() + ", not the required " + want.keySet();
        for (var entry : want.entrySet()) {
            var expected = entry.getValue();
            var actual = got.get(entry.getKey());
            if (delivery instanceof Positions || delivery instanceof UnorderedValues) {
                if (actual.size() != expected.size()) return "partition " + entry.getKey() + " returned " + actual.size() + " record(s), not the required " + expected.size();
                for (int j = 0; j < actual.size(); j++) if (actual.get(j).offset() != expected.get(j).offset()) return "partition " + entry.getKey() + " returned offset " + actual.get(j).offset() + " where " + expected.get(j).offset() + " was required";
                if (delivery instanceof UnorderedValues && !new HashSet<>(expected.stream().map(NativeConsumerReport.Record::value).toList()).equals(new HashSet<>(actual.stream().map(NativeConsumerReport.Record::value).toList())))
                    return "the values of partition " + entry.getKey() + " differ from the required set";
            } else if (prefix) {
                if (actual.size() < expected.size() || !actual.subList(0, expected.size()).equals(expected)) return "partition " + entry.getKey() + " did not begin with the required records";
                for (int j = 1; j < actual.size(); j++) if (actual.get(j).offset() <= actual.get(j - 1).offset()) return "partition " + entry.getKey() + " returned offsets that do not increase";
            } else if (!actual.equals(expected)) return "partition " + entry.getKey() + " returned " + actual + ", not the required " + expected + " (records and per-partition order)";
        }
        return null;
    }

    private static String describe(OptionalInt code) { return code.isPresent() ? "error " + code.getAsInt() : "no Kafka error"; }
}
