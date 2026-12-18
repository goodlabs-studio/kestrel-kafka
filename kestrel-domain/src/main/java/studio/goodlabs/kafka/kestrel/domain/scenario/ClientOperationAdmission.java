// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport.Ack;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport.Produced;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport.Seeded;
import studio.goodlabs.kafka.kestrel.domain.assertion.ControlLaneReport;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/**
 * The receipts of the client operations that send records, {@code Produce} and {@code SeedRecord} (operation and evidence algebra F1, slice
 * S13). The obligation is derived from the plan, never restated by an author: every such action has exactly one receipt, from its actor, for
 * exactly its records in order (topic, partition, key and value), each acknowledged at an offset or failed with the client's error. An
 * action with no receipt was skipped, so the completion is refused and the run is invalid. A failed acknowledgement is an observation, not
 * an admission failure. Admission (structure and attribution) is kept apart from judgment (whether the outcome satisfies the experiment):
 * the definition states the outcome it requires of each send in a {@link ClientOperationOracle} ({@link OperationJudgment}), which the engine
 * judges from the receipt, and the independent evidence (the exact log, the retry identity) is judged beside it, never instead of it.
 *
 * <p>{@code Metadata} (the native refresh) is deliberately not here. A native client does not expose its answer and no catalogue verdict
 * reads it, so it is ordinal-only by design ({@link ActorReportContract#ordinalOnlyByDesign}); the inventory test fails if a verdict ever
 * refers to one.
 */
public final class ClientOperationAdmission {
    private ClientOperationAdmission() {}

    private static void require(boolean ok, String why) {
        if (!ok) throw new IllegalArgumentException(why);
    }

    /** Whether the action is one this family answers. */
    public static boolean supports(Action a) {
        return a instanceof Produce || a instanceof SeedRecord || a instanceof AwaitAcks || a instanceof BeginTransaction || a instanceof EndTransaction || a instanceof AbandonTransaction;
    }

    /** Whether the plan sends records (a Produce, a SeedRecord, or the records of an {@code AwaitAcks} that drains what {@code QueueProduce} queued). */
    public static boolean sends(ActorWorkload plan) {
        return plan.operations().stream().anyMatch(a -> a instanceof Produce || a instanceof SeedRecord || a instanceof AwaitAcks);
    }

    /** Whether the plan begins, ends or abandons a transaction. */
    public static boolean movesTransaction(ActorWorkload plan) {
        return plan.operations().stream().anyMatch(a -> a instanceof BeginTransaction || a instanceof EndTransaction || a instanceof AbandonTransaction);
    }

    /**
     * The obligation of a plan that sends records or moves a transaction, stated as the common case: every send must be acknowledged. A definition that expects a
     * failed send states it by its own assertion; this is what catalogue construction and the composition of an inserted send state.
     */
    public static Optional<ClientOperationOracle> oracle(ActorWorkload plan) {
        var expected = new ArrayList<ClientOperationOracle.Expected>();
        for (var planned : plan.actions()) {
            if (supports(planned.action())) expected.add(new ClientOperationOracle.Expected(new ActionRef(planned.id()), ClientOperationOracle.Outcome.ACKNOWLEDGED));
        }
        return expected.isEmpty() ? Optional.empty() : Optional.of(new ClientOperationOracle(expected));
    }

    /**
     * Admits the receipts of {@code actions} (the whole plan, or the prefix of it reported so far): each send action has exactly one receipt
     * of its own shape and identity and no receipt answers anything else. {@code control} are the control-lane receipts, which say which
     * partition a name was bound to before a {@code Produce} that addresses it.
     */
    public static void validate(String topic, Map<ActionId, Action> actions, List<ControlLaneReport.Receipt> control,
            List<ClientOperationReport.Receipt> receipts) {
        validate(topic, actions, control, receipts, true);
    }

    /** What one record queued by a {@code QueueProduce} must have been acknowledged as: its topic, its partition (resolved when it was queued) and the record. */
    private record Queued(String topic, int partition, ActorWorkload.Record record) {}

    /**
     * As {@link #validate(String,Map,List,List)}; with {@code complete} false the actions are only a prefix of a plan being reported one action at a time, so
     * records still queued at its end are not yet an undrained queue (the whole plan is validated again, complete, when it ends).
     */
    public static void validate(String topic, Map<ActionId, Action> actions, List<ControlLaneReport.Receipt> control,
            List<ClientOperationReport.Receipt> receipts, boolean complete) {
        var remaining = new HashMap<ActionId, ClientOperationReport.Receipt>();
        var queued = new HashMap<String, List<Queued>>();
        for (var r : receipts) require(remaining.put(r.action(), r) == null, "duplicate client operation receipt");
        var named = new HashMap<ActionId, ControlLaneReport.PartitionBinding>();
        for (var c : control) if (c instanceof ControlLaneReport.PartitionBinding b) named.put(b.action(), b);
        var bound = new HashMap<String, Integer>();
        var open = new java.util.HashSet<String>();
        var identities = new HashMap<String, ClientOperationReport.Identity>();
        for (var e : new LinkedHashMap<>(actions).entrySet()) {
            var action = e.getValue();
            if (action instanceof BeginTransaction b) {
                var r = remaining.remove(e.getKey());
                require(r instanceof ClientOperationReport.Began x && x.actor().equals(b.actor()), "missing or foreign BeginTransaction receipt " + e.getKey());
                var began = (ClientOperationReport.Began) r;
                identity(identities, b.actor(), began.identity(), e.getKey());
                if (began.completed()) open.add(b.actor());
            } else if (action instanceof EndTransaction end) {
                var r = remaining.remove(e.getKey());
                require(r instanceof ClientOperationReport.Ended x && x.actor().equals(end.actor()) && x.commit() == end.commit(),
                        "missing or foreign EndTransaction receipt " + e.getKey());
                var ended = (ClientOperationReport.Ended) r;
                identity(identities, end.actor(), ended.identity(), e.getKey());
                if (ended.completed()) {
                    require(open.remove(end.actor()), "EndTransaction receipt " + e.getKey() + " reports a transaction ended that the client never began");
                }
            } else if (action instanceof AbandonTransaction abandon) {
                var r = remaining.remove(e.getKey());
                require(r instanceof ClientOperationReport.Abandoned x && x.actor().equals(abandon.actor()) && x.abortAttempted() == abandon.attemptAbort(),
                        "missing or foreign AbandonTransaction receipt " + e.getKey());
                open.remove(abandon.actor());
            } else if (action instanceof BindPartition b) {
                var p = named.get(e.getKey());
                if (p != null && p.owned().size() == 1) bound.putIfAbsent(b.name(), p.owned().get(0));
            } else if (action instanceof Produce p) {
                var r = remaining.remove(e.getKey());
                require(r instanceof Produced x && x.actor().equals(p.actor()) && x.acks().size() == p.records().size(),
                        "missing or foreign Produce receipt " + e.getKey());
                var acks = ((Produced) r).acks();
                for (int i = 0; i < acks.size(); i++) record("Produce", p.topic().resolve(topic), p.records().get(i), acks.get(i), bound, e.getKey());
            } else if (action instanceof QueueProduce q) {
                var queue = queued.computeIfAbsent(q.actor(), x -> new ArrayList<>());
                for (var rec : q.records()) {
                    queue.add(new Queued(q.topic().resolve(topic), partition(rec, bound, "QueueProduce", e.getKey()), rec));
                }
            } else if (action instanceof AwaitAcks a) {
                var r = remaining.remove(e.getKey());
                require(r instanceof Produced x && x.actor().equals(a.actor()), "missing or foreign AwaitAcks receipt " + e.getKey());
                var queue = queued.remove(a.actor());
                var acks = ((Produced) r).acks();
                require(queue != null && queue.size() == acks.size(), "AwaitAcks receipt " + e.getKey() + " does not answer the records queued for " + a.actor());
                for (int i = 0; i < acks.size(); i++) {
                    var want = queue.get(i);
                    match("AwaitAcks", want.topic(), want.partition(), want.record(), acks.get(i), e.getKey());
                }
            } else if (action instanceof SeedRecord s) {
                var r = remaining.remove(e.getKey());
                require(r instanceof Seeded, "missing or foreign SeedRecord receipt " + e.getKey());
                var ack = ((Seeded) r).ack();
                require(ack.topic().equals(s.topic()) && ack.partition() == s.partition() && ack.key() == null && ack.value().equals(s.value()),
                        "SeedRecord receipt " + e.getKey() + " differs from the record it seeded");
            }
        }
        require(remaining.isEmpty(), "foreign client operation receipt " + remaining.keySet());
        require(!complete || queued.isEmpty(), "records queued by " + queued.keySet() + " were never drained by an AwaitAcks");
    }

    /**
     * The identity one client holds is one producer whose epoch only grows: a receipt that names another producer id for the same actor, or an
     * older epoch than the one it reported before, is not the transition of that client.
     */
    private static void identity(Map<String, ClientOperationReport.Identity> seen, String actor, Optional<ClientOperationReport.Identity> reported, ActionId id) {
        if (reported.isEmpty()) return;
        var now = reported.get();
        var before = seen.put(actor, now);
        require(before == null || before.producerId() == now.producerId() && before.epoch() <= now.epoch(),
                "the identity reported by " + id + " (producer " + now.producerId() + " epoch " + now.epoch() + ") is not that of its client, which held producer "
                        + (before == null ? "" : before.producerId() + " epoch " + before.epoch()));
    }

    private static int partition(ActorWorkload.Record declared, Map<String, Integer> bound, String what, ActionId id) {
        Integer partition = declared.partition() instanceof Fixed f ? Integer.valueOf(f.partition()) : bound.get(((Bound) declared.partition()).name());
        require(partition != null, what + " " + id + " addresses a partition that was never bound");
        return partition;
    }

    /** The one comparison of an acknowledgement with the record it answers, for a synchronous {@code Produce} and for a record a queue drained alike. */
    private static void record(String what, String topic, ActorWorkload.Record declared, Ack ack, Map<String, Integer> bound, ActionId id) {
        match(what, topic, partition(declared, bound, what, id), declared, ack, id);
    }

    private static void match(String what, String topic, int partition, ActorWorkload.Record declared, Ack ack, ActionId id) {
        require(ack.topic().equals(topic) && ack.partition() == partition && Objects.equals(ack.key(), declared.key()) && ack.value().equals(declared.value()),
                what + " receipt " + id + " differs from the record it sent");
    }
}
