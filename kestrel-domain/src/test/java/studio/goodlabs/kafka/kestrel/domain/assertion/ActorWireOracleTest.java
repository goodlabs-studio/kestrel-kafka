// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle.Match;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport.Kind;

/**
 * #455: an exact-wire response a typed actor plan declares is judged from what the client reports it received. A response that
 * is not reported is never judged as received (the evidence is missing, so the run is invalid), a differing one fails, a
 * matching one passes.
 */
class ActorWireOracleTest {
    private static final ActorWireOracle ORACLE = new ActorWireOracle(List.of(
            new ActorWireOracle.Expected(ActionRef.generated(2), Kind.PRODUCE, Match.EXACT, List.of(10), OptionalLong.empty()),
            new ActorWireOracle.Expected(ActionRef.generated(3), Kind.LIST_OFFSET, Match.EXACT, List.of(0), OptionalLong.of(7)),
            new ActorWireOracle.Expected(ActionRef.generated(4), Kind.ROUTING, Match.EXACT, List.of(0, 0), OptionalLong.empty()),
            new ActorWireOracle.Expected(ActionRef.generated(5), Kind.TRANSACTION, Match.NONZERO, List.of(), OptionalLong.empty()),
            new ActorWireOracle.Expected(ActionRef.generated(6), Kind.GROUP, Match.EXACT, List.of(0), OptionalLong.of(3)),
            new ActorWireOracle.Expected(ActionRef.generated(7), Kind.TRANSACTION, Match.ANY, List.of(), OptionalLong.empty()),
            new ActorWireOracle.Expected(ActionRef.generated(8), Kind.PARTITION_READ, Match.EXACT, List.of(74), OptionalLong.empty())));

    private static ActorWireReport.Response got(int ordinal, Kind kind, long offset, int... errors) {
        var codes = new ArrayList<Integer>();
        for (int e : errors) codes.add(e);
        return new ActorWireReport.Response(ActionId.generated(ordinal), kind, codes, offset < 0 ? OptionalLong.empty() : OptionalLong.of(offset));
    }
    private static List<ActorWireReport.Response> complete() {
        return List.of(got(2, Kind.PRODUCE, -1, 10), got(3, Kind.LIST_OFFSET, 7, 0), got(4, Kind.ROUTING, -1, 0, 0), got(5, Kind.TRANSACTION, -1, 48),
                got(6, Kind.GROUP, 3, 0), got(7, Kind.TRANSACTION, -1, 0), got(8, Kind.PARTITION_READ, -1, 74));
    }
    private static List<ActorWireReport.Response> with(ActorWireReport.Response replacement) {
        var all = new ArrayList<ActorWireReport.Response>();
        for (var r : complete()) all.add(r.action().equals(replacement.action()) ? replacement : r);
        return all;
    }
    private static boolean passes(List<ActorWireReport.Response> responses) {
        return ORACLE.evaluate(new Evidence(List.of(), Map.of(), Optional.of(new ActorWireReport(responses)))).passed();
    }
    private static void invalid(List<ActorWireReport.Response> responses) {
        try { ORACLE.evaluate(new Evidence(List.of(), Map.of(), Optional.of(new ActorWireReport(responses)))); } catch (AssertionEvidenceException expected) { return; }
        throw new AssertionError("a response that was not reported was judged");
    }
    private static void check(boolean condition) { if (!condition) throw new AssertionError(); }

    @Test void completeMatchingResponsesPass() {
        check(passes(complete()));
        // an unconstrained refusal or any answer is satisfied by whatever the client received
        check(passes(with(got(5, Kind.TRANSACTION, -1, 51))));
        check(passes(with(got(7, Kind.TRANSACTION, -1, 48))));
    }

    @Test void aResponseThatWasNotReportedIsInvalidNeverAPass() {
        try { ORACLE.evaluate(new Evidence(List.of(), Map.of(), Optional.empty())); throw new AssertionError("judged without a report"); }
        catch (AssertionEvidenceException expected) { /* invalid */ }
        for (int ordinal = 2; ordinal <= 8; ordinal++) {
            int missing = ordinal;
            invalid(complete().stream().filter(r -> !r.action().equals(ActionId.generated(missing))).toList());
        }
        var sends = new KafkaWorkloadReport(List.of(), KafkaWorkloadReport.DeliverySemantics.EXACTLY_ONCE);
        try { ORACLE.evaluate(new Evidence(List.of(), Map.of(), Optional.of(sends))); throw new AssertionError("judged on another report"); }
        catch (AssertionEvidenceException expected) { /* invalid */ }
    }

    @Test void aResponseReportedAtAnotherOrdinalOrOfAnotherKindIsNotTheDeclaredOne() {
        invalid(complete().stream().map(r -> r.action().equals(ActionId.generated(2)) ? got(9, Kind.PRODUCE, -1, 10) : r).toList());
        invalid(with(got(2, Kind.GROUP, -1, 10)));
    }

    @Test void aDifferingErrorCodeFails() {
        check(!passes(with(got(2, Kind.PRODUCE, -1, 0))));
        check(!passes(with(got(3, Kind.LIST_OFFSET, 7, 1))));
        check(!passes(with(got(4, Kind.ROUTING, -1, 0, 15))));
        check(!passes(with(got(4, Kind.ROUTING, -1, 15, 0))));
        check(!passes(with(got(8, Kind.PARTITION_READ, -1, 0))));
    }

    @Test void aRefusalThatWasDeclaredIsNotSatisfiedBySuccess() {
        check(!passes(with(got(5, Kind.TRANSACTION, -1, 0))));
    }

    @Test void aDifferingOffsetFails() {
        check(!passes(with(got(3, Kind.LIST_OFFSET, 8, 0))));
        check(!passes(with(got(6, Kind.GROUP, 4, 0))));
        check(!passes(with(got(6, Kind.GROUP, -1, 0))));
    }

    @Test void aMalformedReportOrObligationIsRefused() {
        for (Runnable bad : List.<Runnable>of(
                () -> new ActorWireReport(List.of()),
                () -> new ActorWireReport(List.of(got(2, Kind.PRODUCE, -1, 0), got(2, Kind.PRODUCE, -1, 0))),
                () -> got(0, Kind.PRODUCE, -1, 0),
                () -> new ActorWireReport.Response(ActionId.generated(1), Kind.PRODUCE, List.of(), OptionalLong.empty()),
                () -> new ActorWireReport.Response(ActionId.generated(1), Kind.PRODUCE, List.of(70000), OptionalLong.empty()),
                () -> new ActorWireReport.Response(ActionId.generated(1), Kind.PRODUCE, List.of(0, 0, 0), OptionalLong.empty()),
                () -> got(1, Kind.LIST_OFFSET, -1, 0).offset().orElseThrow(),
                () -> new ActorWireOracle.Expected(ActionRef.generated(1), Kind.ROUTING, Match.ANY, List.of(), OptionalLong.empty()),
                () -> new ActorWireOracle.Expected(ActionRef.generated(1), Kind.PRODUCE, Match.EXACT, List.of(), OptionalLong.empty()),
                () -> new ActorWireOracle.Expected(ActionRef.generated(1), Kind.PRODUCE, Match.EXACT, List.of(0, 0), OptionalLong.empty()),
                () -> new ActorWireOracle.Expected(ActionRef.generated(1), Kind.TRANSACTION, Match.ANY, List.of(0), OptionalLong.empty()),
                () -> new ActorWireOracle(List.of()))) {
            try { bad.run(); } catch (IllegalArgumentException | NullPointerException | java.util.NoSuchElementException expected) { continue; }
            throw new AssertionError("malformed wire evidence accepted");
        }
    }
}
