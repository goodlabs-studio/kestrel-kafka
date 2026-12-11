// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ReadbackOracle;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/**
 * The data reads a typed plan declares (Readback, ReadTopics, ReadValuesWindow, NoCommittedRecords) and the receipts that
 * answer them (#455). The obligation is derived from the plan, never restated by an author; admission checks that a receipt
 * is for exactly such an action, of its kind, in its topics and partition and (for a window) read for its duration. Whether
 * the records are the declared ones is judged by {@link ActorReadOracle}, and a receipt that is absent is not an admission
 * failure: the oracle finds the evidence missing and the run is invalid. A ReadValuesWindow that names a log witness is
 * answered by {@link NamedLogReadAdmission} instead and is not an actor read.
 */
public final class ActorReadAdmission {
    private ActorReadAdmission() {}

    private static void require(boolean ok, String why) { if (!ok) throw new IllegalArgumentException(why); }

    /** Whether the action is one this family answers or one that is not a data read at all and needs no such receipt. */
    public static boolean supports(Action a) { return kind(a) != null || a instanceof ReadValuesWindow; }

    /** The receipt kind that answers the action, or null when it is not an actor read. */
    public static ActorReadReport.Kind kind(Action a) {
        if (a instanceof Readback) return ActorReadReport.Kind.READBACK;
        if (a instanceof ReadTopics) return ActorReadReport.Kind.READ_TOPICS;
        if (a instanceof NoCommittedRecords) return ActorReadReport.Kind.NO_COMMITTED_RECORDS;
        if (a instanceof ReadValuesWindow w && w.logWitness().isEmpty()) return ActorReadReport.Kind.READ_WINDOW;
        return null;
    }

    private static ReadbackOracle.ExpectedRecord record(Catalogue.ExpectedRecord r) {
        return new ReadbackOracle.ExpectedRecord(r.partition(), r.offset(), r.key(), r.value());
    }

    private static ActorReadOracle.Expected expected(String topic, int ordinal, Action a) {
        if (a instanceof Readback r) {
            return new ActorReadOracle.Prefix(ordinal, ActorReadReport.Kind.READBACK, r.isolation(),
                    List.of(new ActorReadOracle.TopicPrefix(topic, r.records().stream().map(ActorReadAdmission::record).toList())));
        }
        if (a instanceof ReadTopics r) {
            return new ActorReadOracle.Prefix(ordinal, ActorReadReport.Kind.READ_TOPICS, r.isolation(), r.topics().stream()
                    .map(t -> new ActorReadOracle.TopicPrefix(t.topic(), t.records().stream().map(ActorReadAdmission::record).toList())).toList());
        }
        if (a instanceof NoCommittedRecords r) {
            return new ActorReadOracle.Window(ordinal, ActorReadReport.Kind.NO_COMMITTED_RECORDS,
                    studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation.READ_COMMITTED, topic, r.partition(), List.of());
        }
        var w = (ReadValuesWindow) a;
        return new ActorReadOracle.Window(ordinal, ActorReadReport.Kind.READ_WINDOW, w.isolation(), w.topic().isEmpty() ? topic : w.topic(), w.partition(), w.values());
    }

    /** The obligation every data read of the plan states, by action ordinal; empty when the plan reads nothing. */
    public static Optional<ActorReadOracle> oracle(String topic, Map<Integer, Action> actions) {
        var reads = new ArrayList<ActorReadOracle.Expected>();
        for (var entry : new TreeMap<>(actions).entrySet()) {
            if (kind(entry.getValue()) != null) reads.add(expected(topic, entry.getKey(), entry.getValue()));
        }
        return reads.isEmpty() ? Optional.empty() : Optional.of(new ActorReadOracle(reads));
    }

    public static Optional<ActorReadOracle> oracle(ActorWorkload plan) {
        var indexed = new TreeMap<Integer, Action>();
        for (int i = 0; i < plan.actions().size(); i++) indexed.put(i + 1, plan.actions().get(i));
        return oracle(plan.topic(), indexed);
    }

    /** Admit exactly the receipts the plan's reads can have. A missing receipt is left to the oracle. */
    public static void validate(String topic, Map<Integer, Action> actions, List<ActorReadReport.Read> reads) {
        var seen = new HashSet<Integer>();
        for (var read : reads) {
            var action = actions.get(read.ordinal());
            require(action != null && read.kind() == kind(action) && seen.add(read.ordinal()), "foreign or misattributed read receipt " + read.ordinal());
            var declared = expected(topic, read.ordinal(), action);
            if (declared instanceof ActorReadOracle.Prefix prefix) {
                var topics = new HashSet<String>();
                prefix.topics().forEach(t -> topics.add(t.topic()));
                require(read.elapsedMillis() == 0 && read.records().stream().allMatch(r -> topics.contains(r.topic())), "read of an undeclared topic");
            } else if (declared instanceof ActorReadOracle.Window window) {
                int duration = action instanceof NoCommittedRecords n ? n.durationMillis() : ((ReadValuesWindow) action).durationMillis();
                require(read.elapsedMillis() >= duration, "window read for less than its declared duration");
                require(read.records().stream().allMatch(r -> r.topic().equals(window.topic()) && r.partition() == window.partition()),
                        "read outside the declared window");
            }
        }
    }
}
