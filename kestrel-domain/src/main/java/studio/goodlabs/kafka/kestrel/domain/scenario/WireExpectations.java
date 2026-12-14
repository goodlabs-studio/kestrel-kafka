// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle.Expected;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle.Match;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport.Kind;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;

/**
 * What an authored plan requires of the response of each of its exact-wire requests (consolidation design 8, #525 S21): the request
 * (the action) holds none of it, and this collects it, beside the plan, into the one {@link ActorWireOracle} the definition states. An
 * author adds the request to the plan and states its expectation with the {@link ActionRef} the plan handed back, so the request and the
 * expectation are two statements that never share a record.
 */
public final class WireExpectations {
    private final List<Expected> expected = new ArrayList<>();
    private final List<ActorWireOracle.Distinct> distinct = new ArrayList<>();

    /** The response of {@code action} must be exactly the error {@code code} (the only error the response states). */
    public WireExpectations error(ActionRef action, Kind kind, int code) {
        expected.add(new Expected(action, kind, Match.EXACT, List.of(code), OptionalLong.empty()));
        return this;
    }

    /** A successful ListOffsets or group offset fetch that answers exactly {@code offset}. */
    public WireExpectations answers(ActionRef action, Kind kind, long offset) {
        expected.add(new Expected(action, kind, Match.EXACT, List.of(0), OptionalLong.of(offset)));
        return this;
    }

    /** The routing exchange of a group and a transaction coordinator: the two errors its two answers must have. */
    public WireExpectations routing(ActionRef action, int groupError, int transactionError) {
        expected.add(new Expected(action, Kind.ROUTING, Match.EXACT, List.of(groupError, transactionError), OptionalLong.empty()));
        return this;
    }

    /** Any error but success. */
    public WireExpectations refused(ActionRef action, Kind kind) {
        expected.add(new Expected(action, kind, Match.NONZERO, List.of(), OptionalLong.empty()));
        return this;
    }

    /** Whatever the response is: the exchange is observed, never judged. */
    public WireExpectations observed(ActionRef action, Kind kind) {
        expected.add(new Expected(action, kind, Match.ANY, List.of(), OptionalLong.empty()));
        return this;
    }

    /** The identity issued to the InitProducerId answered to {@code later} must differ from the one issued to {@code earlier}. */
    public WireExpectations distinctIdentity(ActionRef later, ActionRef earlier) {
        distinct.add(new ActorWireOracle.Distinct(later, earlier));
        return this;
    }

    public WireExpectations produce(ActionRef action, int code) { return error(action, Kind.PRODUCE, code); }
    public WireExpectations partitionRead(ActionRef action, int code) { return error(action, Kind.PARTITION_READ, code); }
    public WireExpectations listOffset(ActionRef action, long offset) { return answers(action, Kind.LIST_OFFSET, offset); }
    public WireExpectations group(ActionRef action, int code) { return error(action, Kind.GROUP, code); }
    public WireExpectations groupOffset(ActionRef action, long offset) { return answers(action, Kind.GROUP, offset); }
    public WireExpectations transaction(ActionRef action, int code) { return error(action, Kind.TRANSACTION, code); }
    public WireExpectations transactionRefused(ActionRef action) { return refused(action, Kind.TRANSACTION); }
    public WireExpectations transactionObserved(ActionRef action) { return observed(action, Kind.TRANSACTION); }

    /** The one-request statement: the exact error {@code code} of the response of {@code action}, as an assertion of its own. */
    public static ActorWireOracle only(ActionRef action, Kind kind, int code) {
        return new ActorWireOracle(List.of(new Expected(action, kind, Match.EXACT, List.of(code), OptionalLong.empty())));
    }

    /** The exact Produce response error of the action at the 1-based position {@code ordinal} of a plan of generated ids. */
    public static ActorWireOracle produceAt(int ordinal, int code) { return only(ActionRef.generated(ordinal), Kind.PRODUCE, code); }

    /** The exact error of the partition read at the 1-based position {@code ordinal} of a plan of generated ids. */
    public static ActorWireOracle partitionReadAt(int ordinal, int code) { return only(ActionRef.generated(ordinal), Kind.PARTITION_READ, code); }

    /** {@code others}, then the statement of the collected expectations, for a definition that lists its assertions at once. */
    public List<studio.goodlabs.kafka.kestrel.domain.assertion.Assertion> with(studio.goodlabs.kafka.kestrel.domain.assertion.Assertion... others) {
        var all = new ArrayList<studio.goodlabs.kafka.kestrel.domain.assertion.Assertion>(List.of(others));
        oracle().ifPresent(all::add);
        return all;
    }

    public boolean isEmpty() { return expected.isEmpty(); }

    /** The assertion that states the collected expectations; empty when the plan has no exact-wire request. */
    public Optional<ActorWireOracle> oracle() { return expected.isEmpty() ? Optional.empty() : Optional.of(new ActorWireOracle(expected, distinct)); }
}
