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
 * GroupExchange, TransactionExchange, EstablishRouting) and the receipts that answer them (#455). The request states no expectation
 * (#525, S21): the definition states one per request ({@link #requireJudged}), as an author does. Admission checks that a receipt is for exactly such an action, of its kind, with the
 * shape the response can have (the error codes it states, an offset only where the response answers one); whether the received codes and offset are the ones the definition states is judged by {@link ActorWireOracle},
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

    /**
     * The kind of response the definition states an expectation for: every exact-wire request of {@link #kind}, and a Fetch v16, whose answer is
     * reported by its own receipt ({@link TopicIdFetchAdmission}) but whose error is judged here like any other partition read. A Fetch v13 is judged by
     * its {@code TopicIdFetchOracle}, which also states the extent.
     */
    public static ActorWireReport.Kind judgedKind(Action a) {
        if (a instanceof WirePartitionRead r && r.version() == 16) return ActorWireReport.Kind.PARTITION_READ;
        return kind(a);
    }

    /**
     * Whether the definition states, for every exact-wire request of the plan, what its response must be, and for nothing else (#525, S21).
     * The request holds no expectation: a plan that declares a request the definition does not judge would let the run pass without the
     * observation, and an assertion for an action that is not such a request judges nothing. Each statement is checked for the shape the
     * response can have (the number of error codes, an offset only where the response answers one) and the group recovery exchanges for what
     * their algorithm can end in.
     */
    public static void requireJudged(ActorWorkload plan, List<ActorWireOracle> oracles) { requireJudged(plan.actions(), oracles); }

    public static void requireJudged(List<PlannedAction> actions, List<ActorWireOracle> oracles) {
        var order = new HashMap<ActionId, Integer>();
        for (int i = 0; i < actions.size(); i++) order.put(actions.get(i).id(), i);
        var stated = new LinkedHashMap<ActionId, ActorWireOracle.Expected>();
        for (var oracle : oracles) for (var e : oracle.responses()) require(stated.put(e.action().id(), e) == null, "two assertions state what the response of action " + e.action() + " must be");
        for (var planned : actions) {
            var kind = judgedKind(planned.action());
            if (kind == null) continue;
            var e = stated.remove(planned.id());
            require(e != null, "the plan declares the exact-wire request '" + planned.id() + "' but the definition states no expectation of its response");
            require(e.kind() == kind, "the assertion for action '" + planned.id() + "' states a " + e.kind() + " response, but the action is a " + kind + " request");
            boolean success = e.match() == ActorWireOracle.Match.EXACT && e.errors().stream().allMatch(c -> c == 0);
            boolean answersOffset = planned.action() instanceof WireListOffset || planned.action() instanceof GroupExchange g && g.operation() == GroupOperation.FETCH;
            require(e.offset().isPresent() == (answersOffset && success), "the expectation of action '" + planned.id() + "' must state an offset exactly when the response answers one successfully");
            if (planned.action() instanceof GroupExchange g) {
                boolean exact = e.match() == ActorWireOracle.Match.EXACT;
                require(g.operation() != GroupOperation.DISCOVER && g.operation() != GroupOperation.JOIN_STABLE && g.operation() != GroupOperation.SYNC_OR_REJOIN || exact && e.errors().equals(List.of(0)),
                        "a group recovery exchange ends in success: action '" + planned.id() + "'");
                require(g.operation() != GroupOperation.JOIN_PHASE_ONE || exact && e.errors().equals(List.of(79)), "a first join is answered MEMBER_ID_REQUIRED: action '" + planned.id() + "'");
            }
        }
        for (var oracle : oracles) for (var d : oracle.distinct()) {
            var later = order.containsKey(d.later().id()) ? actions.get(order.get(d.later().id())).action() : null;
            var earlier = order.containsKey(d.earlier().id()) ? actions.get(order.get(d.earlier().id())).action() : null;
            require(later instanceof TransactionExchange l && l.operation() == TransactionOperation.INIT && earlier instanceof TransactionExchange e && e.operation() == TransactionOperation.INIT
                    && l.actor().equals(e.actor()) && order.get(d.earlier().id()) < order.get(d.later().id()),
                    "a distinct identity names " + d.later() + " and " + d.earlier() + ", which are not two InitProducerId exchanges of one actor in that order");
        }
        require(stated.isEmpty(), "an exact-wire assertion names action(s) " + stated.keySet() + ", which are not exact-wire requests of the plan");
    }

    /** Admit exactly the receipts the plan's exact-wire requests can have. A missing receipt is left to the oracle. */
    public static void validate(Map<ActionId, Action> actions, List<ActorWireReport.Response> responses) {
        var seen = new HashSet<ActionId>();
        for (var response : responses) {
            var action = actions.get(response.action());
            require(action != null && response.kind() == kind(action) && seen.add(response.action()),
                    "foreign or misattributed wire response receipt " + response.action());
            int answers = kind(action) == ActorWireReport.Kind.ROUTING ? 2 : 1;
            require(response.errors().size() == answers, "wire response receipt " + response.action() + " must state " + answers + " error code(s)");
            // A response answers an offset only to ListOffsets and to a group offset fetch; whether it is the declared one is the oracle's verdict.
            boolean carries = action instanceof WireListOffset || action instanceof GroupExchange g && g.operation() == GroupOperation.FETCH;
            require(carries || response.offset().isEmpty(), "wire response receipt " + response.action() + " carries an offset the response cannot have");
            require(response.identity().isEmpty() || action instanceof TransactionExchange t && t.operation() == TransactionOperation.INIT, "wire response receipt " + response.action() + " carries an identity the response cannot have");
        }
    }
}
