// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/**
 * The data reads a typed plan declares (Readback, ReadTopics, ReadValuesWindow, NoCommittedRecords) and the receipts that answer them (#455). A read is a
 * request (#525, S21): it names the topics and partitions, the isolation, how much to read and for how long, and holds no record it expects. What the
 * records must be is the definition's {@link ActorReadOracle}, stated once for every read ({@link OperationJudgment}); admission checks that a receipt is
 * for exactly such an action, of its kind, in its topics and partition and (for a window) read for its duration, and that a statement agrees with the
 * request it judges ({@link #shape}). Whether the records are the stated ones is judged by {@link ActorReadOracle}, and a receipt that is absent is not an
 * admission failure: the oracle finds the evidence missing and the run is invalid. A ReadValuesWindow that names a log witness is answered by the same
 * receipt and is judged by the {@link ActorReadOracle.Log} statement the request requires: the comparison with the independent witness is the definition's.
 */
public final class ActorReadAdmission {
    private ActorReadAdmission() {}

    private static void require(boolean ok, String why) { if (!ok) throw new IllegalArgumentException(why); }

    /** Whether the action is one this family answers or one that is not a data read at all and needs no such receipt. */
    public static boolean supports(Action a) { return kind(a) != null; }

    /** The receipt kind that answers the action, or null when it is not an actor read. A window has one receipt whether or not it names a log witness. */
    public static ActorReadReport.Kind kind(Action a) {
        if (a instanceof Readback) return ActorReadReport.Kind.READBACK;
        if (a instanceof ReadTopics) return ActorReadReport.Kind.READ_TOPICS;
        if (a instanceof NoCommittedRecords) return ActorReadReport.Kind.NO_COMMITTED_RECORDS;
        if (a instanceof ReadValuesWindow) return ActorReadReport.Kind.READ_WINDOW;
        return null;
    }

    /** The topics a read addresses, in order. */
    static List<String> topics(String topic, Action a) {
        if (a instanceof Readback) return List.of(topic);
        if (a instanceof ReadTopics r) return r.topics().stream().map(TopicRead::topic).toList();
        if (a instanceof NoCommittedRecords r) return List.of(r.topic().resolve(topic));
        var w = (ReadValuesWindow) a;
        return List.of(w.topic().isEmpty() ? topic : w.topic());
    }

    /** The isolation a read is performed at. */
    static studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation isolation(Action a) {
        if (a instanceof Readback r) return r.isolation();
        if (a instanceof ReadTopics r) return r.isolation();
        if (a instanceof NoCommittedRecords) return studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_COMMITTED;
        return ((ReadValuesWindow) a).isolation();
    }

    private static Map<Integer, Integer> counts(List<ReadExtent> extent) {
        var out = new LinkedHashMap<Integer, Integer>();
        for (var e : extent) out.put(e.partition(), e.records());
        return out;
    }

    private static Map<Integer, Integer> counts(ActorReadOracle.TopicPrefix prefix) {
        var out = new LinkedHashMap<Integer, Integer>();
        for (var r : prefix.records()) out.merge(r.partition(), 1, Integer::sum);
        return out;
    }

    /**
     * Whether the statement the definition makes of one read agrees with the request it judges: its kind, its isolation, the topics and partitions it
     * names, and for a prefix read as many records per partition as the request asks to read (a statement of fewer would leave records unjudged and of more
     * could never hold). The records themselves are the oracle's verdict.
     */
    static void shape(String topic, ActionId id, Action action, ActorReadOracle.Expected stated) {
        require(stated.kind() == kind(action), "the read statement for action '" + id + "' is a " + stated.kind() + " statement, but the action is a " + kind(action) + " read");
        require(stated.isolation() == isolation(action), "the read statement for action '" + id + "' states isolation " + stated.isolation() + ", but the read is performed at " + isolation(action));
        if (stated instanceof ActorReadOracle.Prefix prefix) {
            var topics = prefix.topics().stream().map(ActorReadOracle.TopicPrefix::topic).toList();
            require(topics.equals(topics(topic, action)), "the read statement for action '" + id + "' names topics " + topics + ", not the topics " + topics(topic, action) + " the read addresses");
            if (action instanceof Readback r) require(counts(prefix.topics().get(0)).equals(counts(r.extent())), "the read statement for action '" + id + "' states other records per partition than the read asks for");
            else for (int i = 0; i < prefix.topics().size(); i++)
                require(counts(prefix.topics().get(i)).equals(counts(((ReadTopics) action).topics().get(i).extent())), "the read statement for action '" + id + "' states other records per partition than the read of topic " + prefix.topics().get(i).topic() + " asks for");
        } else if (stated instanceof ActorReadOracle.Log agreement) {
            var window = action instanceof ReadValuesWindow w ? w : null;
            require(window != null && !window.logWitness().isEmpty(), "the read statement for action '" + id + "' compares the window with a log witness, but the window names none");
            require(agreement.witness().equals(window.logWitness()), "the read statement for action '" + id + "' compares the window with witness '" + agreement.witness() + "', not the witness '" + window.logWitness() + "' the request names");
            require(agreement.topic().equals(topics(topic, action).get(0)) && agreement.partition() == window.partition(), "the read statement for action '" + id + "' judges another topic or partition than the window reads");
        } else {
            var window = (ActorReadOracle.Window) stated;
            if (action instanceof ReadValuesWindow named) require(named.logWitness().isEmpty(), "the read statement for action '" + id + "' states values for a window that names log witness '" + named.logWitness() + "': the comparison with that witness is what the request requires");
            int partition = action instanceof NoCommittedRecords n ? n.partition() : ((ReadValuesWindow) action).partition();
            require(window.topic().equals(topics(topic, action).get(0)) && window.partition() == partition, "the read statement for action '" + id + "' judges another topic or partition than the window reads");
        }
    }

    /** Admit exactly the receipts the plan's reads can have. A missing receipt is left to the oracle. */
    public static void validate(String topic, Map<ActionId, Action> actions, List<ActorReadReport.Read> reads) {
        var seen = new HashSet<ActionId>();
        for (var read : reads) {
            var action = actions.get(read.action());
            require(action != null && read.kind() == kind(action) && seen.add(read.action()), "foreign or misattributed read receipt " + read.action());
            var topics = new HashSet<>(topics(topic, action));
            if (action instanceof Readback || action instanceof ReadTopics) {
                require(read.elapsedMillis() == 0 && read.records().stream().allMatch(r -> topics.contains(r.topic())), "read of an undeclared topic");
                // a prefix read addresses the partitions its extents name: a record of another partition is foreign, whereas further records of an addressed partition
                // are permitted (a prefix says nothing of what follows it)
                var addressed = new HashSet<String>();
                if (action instanceof Readback r) for (var e : r.extent()) addressed.add(topic + "#" + e.partition());
                else for (var t : ((ReadTopics) action).topics()) for (var e : t.extent()) addressed.add(t.topic() + "#" + e.partition());
                require(read.records().stream().allMatch(r -> addressed.contains(r.topic() + "#" + r.partition())), "read of a partition the request did not address");
            } else {
                int partition = action instanceof NoCommittedRecords n ? n.partition() : ((ReadValuesWindow) action).partition();
                int duration = action instanceof NoCommittedRecords n ? n.durationMillis() : ((ReadValuesWindow) action).durationMillis();
                require(read.elapsedMillis() >= duration, "window read for less than its declared duration");
                require(read.records().stream().allMatch(r -> topics.contains(r.topic()) && r.partition() == partition), "read outside the declared window");
            }
        }
    }
}
