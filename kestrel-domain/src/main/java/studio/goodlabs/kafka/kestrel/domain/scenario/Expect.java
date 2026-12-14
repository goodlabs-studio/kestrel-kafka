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

    // ---- data reads -----------------------------------------------------------------------------------------------------------------------------------

    /** A readback of the plan topic must have returned these records, as a prefix of each partition. */
    public static Statement readback(ReadIsolation isolation, List<Catalogue.ExpectedRecord> records) {
        var stated = ReadExpectations.records(records); // copied now: the list an author keeps appending to is not the statement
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

    /** The Metadata answer must carry this topic error, these partitions and these absent brokers. */
    public static Statement metadata(int topicError, List<ActionAnswerOracle.MetadataPartition> partitions, List<Integer> absentBrokers) {
        return answer(a -> new ActionAnswerOracle.Metadata(a, topicError, partitions, absentBrokers));
    }
}
