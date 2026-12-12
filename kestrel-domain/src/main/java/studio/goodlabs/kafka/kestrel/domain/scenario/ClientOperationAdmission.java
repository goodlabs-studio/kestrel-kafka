// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport.Ack;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport.Produced;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport.Seeded;
import studio.goodlabs.kafka.kestrel.domain.assertion.ControlLaneReport;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/**
 * The receipts of the client operations that send records, {@code Produce} and {@code SeedRecord} (operation and evidence algebra F1, slice
 * S13). The obligation is derived from the plan, never restated by an author: every such action has exactly one receipt, from its actor, for
 * exactly its records in order (topic, partition, key and value), each acknowledged at an offset or failed with the client's error. An
 * action with no receipt was skipped, so the completion is refused and the run is invalid. A failed acknowledgement is an observation, not
 * an admission failure: whether the run survives it is judged by the definition's independent evidence (the exact log, the retry identity),
 * exactly as before the receipt existed.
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
        return a instanceof Produce || a instanceof SeedRecord;
    }

    /**
     * Admits the receipts of {@code actions} (the whole plan, or the prefix of it reported so far): each send action has exactly one receipt
     * of its own shape and identity and no receipt answers anything else. {@code control} are the control-lane receipts, which say which
     * partition a name was bound to before a {@code Produce} that addresses it.
     */
    public static void validate(String topic, Map<ActionId, Action> actions, List<ControlLaneReport.Receipt> control,
            List<ClientOperationReport.Receipt> receipts) {
        var remaining = new HashMap<ActionId, ClientOperationReport.Receipt>();
        for (var r : receipts) require(remaining.put(r.action(), r) == null, "duplicate client operation receipt");
        var named = new HashMap<ActionId, ControlLaneReport.PartitionBinding>();
        for (var c : control) if (c instanceof ControlLaneReport.PartitionBinding b) named.put(b.action(), b);
        var bound = new HashMap<String, Integer>();
        for (var e : new LinkedHashMap<>(actions).entrySet()) {
            var action = e.getValue();
            if (action instanceof BindPartition b) {
                var p = named.get(e.getKey());
                if (p != null && p.owned().size() == 1) bound.putIfAbsent(b.name(), p.owned().get(0));
            } else if (action instanceof Produce p) {
                var r = remaining.remove(e.getKey());
                require(r instanceof Produced x && x.actor().equals(p.actor()) && x.acks().size() == p.records().size(),
                        "missing or foreign Produce receipt " + e.getKey());
                var acks = ((Produced) r).acks();
                for (int i = 0; i < acks.size(); i++) record(topic, p.records().get(i), acks.get(i), bound, e.getKey());
            } else if (action instanceof SeedRecord s) {
                var r = remaining.remove(e.getKey());
                require(r instanceof Seeded, "missing or foreign SeedRecord receipt " + e.getKey());
                var ack = ((Seeded) r).ack();
                require(ack.topic().equals(s.topic()) && ack.partition() == s.partition() && ack.key() == null && ack.value().equals(s.value()),
                        "SeedRecord receipt " + e.getKey() + " differs from the record it seeded");
            }
        }
        require(remaining.isEmpty(), "foreign client operation receipt " + remaining.keySet());
    }

    private static void record(String topic, ActorWorkload.Record declared, Ack ack, Map<String, Integer> bound, ActionId id) {
        Integer partition = declared.partition() instanceof Fixed f ? Integer.valueOf(f.partition()) : bound.get(((Bound) declared.partition()).name());
        require(partition != null, "Produce " + id + " addresses a partition that was never bound");
        require(ack.topic().equals(topic) && ack.partition() == partition && Objects.equals(ack.key(), declared.key()) && ack.value().equals(declared.value()),
                "Produce receipt " + id + " differs from the record it sent");
    }
}
