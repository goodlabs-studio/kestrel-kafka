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
            Throttle, TopicVerdicts, Metadata, ProduceAttempt, BatchProduce, AllAcknowledged, NoCompletion, OffsetStaged, PipelineQuiet, FeatureLevel, TimedProduce, StableOffset, ResolutionAbort, KeyedDestinations, Observed {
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

    private static String describe(OptionalInt code) { return code.isPresent() ? "error " + code.getAsInt() : "no Kafka error"; }
}
