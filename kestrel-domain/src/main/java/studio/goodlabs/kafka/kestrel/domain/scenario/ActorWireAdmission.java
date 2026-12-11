// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/**
 * The exact-wire responses a typed plan declares (WireProduce, WireListOffset, WirePartitionRead other than Fetch v13 and v16,
 * GroupExchange, TransactionExchange, EstablishRouting) and the receipts that answer them (#455). The obligation is derived from
 * the plan, never restated by an author. Admission checks that a receipt is for exactly such an action, of its kind, with the
 * shape the response can have (the error codes it states, an offset only where the response answers one); whether the received codes and offset are the declared ones is judged by {@link ActorWireOracle},
 * and a receipt that is absent is not an admission failure: the oracle finds the evidence missing and the run is invalid.
 * Fetch v13 and v16 have their own receipts ({@link TopicIdFetchAdmission}).
 */
public final class ActorWireAdmission {
    private ActorWireAdmission() {}

    private static void require(boolean ok, String why) { if (!ok) throw new IllegalArgumentException(why); }

    /** The receipt kind that answers the action, or null when it is not an exact-wire response of this family. */
    public static ActorWireReport.Kind kind(Action a) {
        if (a instanceof WireProduce) return ActorWireReport.Kind.PRODUCE;
        if (a instanceof WireListOffset) return ActorWireReport.Kind.LIST_OFFSET;
        if (a instanceof WirePartitionRead && !TopicIdFetchAdmission.typed(a)) return ActorWireReport.Kind.PARTITION_READ;
        if (a instanceof GroupExchange) return ActorWireReport.Kind.GROUP;
        if (a instanceof TransactionExchange) return ActorWireReport.Kind.TRANSACTION;
        if (a instanceof EstablishRouting) return ActorWireReport.Kind.ROUTING;
        return null;
    }

    public static boolean supports(Action a) { return kind(a) != null; }

    private static ActorWireOracle.Expected expected(ActionId id, Action a) {
        var kind = kind(a);
        var exact = ActorWireOracle.Match.EXACT;
        if (a instanceof WireProduce p) return new ActorWireOracle.Expected(new ActionRef(id), kind, exact, List.of(p.expectedError()), OptionalLong.empty());
        if (a instanceof WireListOffset l) return new ActorWireOracle.Expected(new ActionRef(id), kind, exact, List.of(0), OptionalLong.of(l.expectedOffset()));
        if (a instanceof WirePartitionRead r) return new ActorWireOracle.Expected(new ActionRef(id), kind, exact, List.of(r.expectedError()), OptionalLong.empty());
        if (a instanceof GroupExchange g) {
            boolean fetched = g.operation() == GroupOperation.FETCH && g.expectedError() == 0;
            return new ActorWireOracle.Expected(new ActionRef(id), kind, exact, List.of(g.expectedError()), fetched ? g.offset() : OptionalLong.empty());
        }
        if (a instanceof TransactionExchange t) {
            return switch (t.outcome()) {
                case EXACT -> new ActorWireOracle.Expected(new ActionRef(id), kind, exact, List.of(t.errorCode()), OptionalLong.empty());
                case NONZERO -> new ActorWireOracle.Expected(new ActionRef(id), kind, ActorWireOracle.Match.NONZERO, List.of(), OptionalLong.empty());
                case ANY -> new ActorWireOracle.Expected(new ActionRef(id), kind, ActorWireOracle.Match.ANY, List.of(), OptionalLong.empty());
            };
        }
        return new ActorWireOracle.Expected(new ActionRef(id), kind, exact, List.of(0, 0), OptionalLong.empty());
    }

    /** The obligation every exact-wire response of the plan states, by action ordinal; empty when the plan declares none. */
    public static Optional<ActorWireOracle> oracle(Map<ActionId, Action> actions) {
        var responses = new ArrayList<ActorWireOracle.Expected>();
        for (var entry : new LinkedHashMap<>(actions).entrySet()) {
            if (kind(entry.getValue()) != null) responses.add(expected(entry.getKey(), entry.getValue()));
        }
        return responses.isEmpty() ? Optional.empty() : Optional.of(new ActorWireOracle(responses));
    }

    public static Optional<ActorWireOracle> oracle(ActorWorkload plan) {
        var indexed = new LinkedHashMap<ActionId, Action>();
        for (var planned : plan.actions()) indexed.put(planned.id(), planned.action());
        return oracle(indexed);
    }

    /** Admit exactly the receipts the plan's exact-wire requests can have. A missing receipt is left to the oracle. */
    public static void validate(Map<ActionId, Action> actions, List<ActorWireReport.Response> responses) {
        var seen = new HashSet<ActionId>();
        for (var response : responses) {
            var action = actions.get(response.action());
            require(action != null && response.kind() == kind(action) && seen.add(response.action()),
                    "foreign or misattributed wire response receipt " + response.action());
            var declared = expected(response.action(), action);
            int answers = declared.kind() == ActorWireReport.Kind.ROUTING ? 2 : 1;
            require(response.errors().size() == answers, "wire response receipt " + response.action() + " must state " + answers + " error code(s)");
            // A response answers an offset only to ListOffsets and to a group offset fetch; whether it is the declared one is the oracle's verdict.
            boolean carries = action instanceof WireListOffset || action instanceof GroupExchange g && g.operation() == GroupOperation.FETCH;
            require(carries || response.offset().isEmpty(), "wire response receipt " + response.action() + " carries an offset the response cannot have");
        }
    }
}
