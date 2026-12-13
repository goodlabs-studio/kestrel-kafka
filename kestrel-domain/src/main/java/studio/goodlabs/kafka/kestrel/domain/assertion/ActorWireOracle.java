// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * The exact-wire responses a typed actor plan declares, judged from what the client reports it received (#455). A
 * response the client did not report is never judged as received: the evidence is missing, not matching. Receipt shape
 * and attribution (action, kind, duplicates, error count, offset presence) are checked at admission, not here.
 */
public record ActorWireOracle(List<Expected> responses, List<Distinct> distinct) implements EvidenceAssertion, ActionReferences {
    @Override public List<ActionRef> references(){
        var all=new java.util.ArrayList<>(responses.stream().map(Expected::action).toList());
        for(var d:distinct){all.add(d.later());all.add(d.earlier());}
        return all.stream().distinct().toList();
    }

    /**
     * The identity issued by the successful InitProducerId answered to {@code later} must differ from the one issued to {@code earlier}
     * (a re-initialization that obtains a new identity). Both responses must be reported with their identity: the claim is judged from what
     * the client received, and a response without one is missing evidence.
     */
    public record Distinct(ActionRef later, ActionRef earlier) {
        public Distinct {
            Objects.requireNonNull(later, "later");
            Objects.requireNonNull(earlier, "earlier");
            if (later.equals(earlier)) throw new IllegalArgumentException("an identity is distinct from another response's, not its own");
        }
    }

    /** How the received error code must relate to the declared one. */
    public enum Match { EXACT, NONZERO, ANY }

    /**
     * One declared response, by the 1-based action of its action. {@code errors} is the exact code per response for
     * {@link Match#EXACT}, and empty for the other matches, which judge a single error code.
     */
    public record Expected(ActionRef action, ActorWireReport.Kind kind, Match match, List<Integer> errors, OptionalLong offset) {
        public Expected {
            Objects.requireNonNull(kind, "kind");
            Objects.requireNonNull(match, "match");
            Objects.requireNonNull(offset, "offset");
            errors = List.copyOf(errors);
            boolean exact = match == Match.EXACT;
            if (exact && errors.size() != (kind == ActorWireReport.Kind.ROUTING ? 2 : 1)
                    || !exact && (!errors.isEmpty() || kind == ActorWireReport.Kind.ROUTING)
                    || errors.stream().anyMatch(e -> e < Short.MIN_VALUE || e > Short.MAX_VALUE)
                    || offset.isPresent() && offset.getAsLong() < 0) {
                throw new IllegalArgumentException("invalid wire response obligation");
            }
        }
    }

    public ActorWireOracle(List<Expected> responses) { this(responses, List.of()); }

    public ActorWireOracle {
        responses = List.copyOf(responses);
        distinct = List.copyOf(distinct);
        if (responses.isEmpty() || responses.stream().map(Expected::action).distinct().count() != responses.size()) {
            throw new IllegalArgumentException("invalid wire response obligations");
        }
        var stated = responses.stream().map(Expected::action).collect(java.util.stream.Collectors.toSet());
        for (var d : distinct) if (!stated.contains(d.later()) || !stated.contains(d.earlier())) throw new IllegalArgumentException("a distinct identity names a response the assertion does not state");
    }

    @Override
    public String name() {
        return "required wire responses";
    }

    @Override
    public boolean requiresWorkload() {
        return true;
    }

    @Override
    public List<WitnessRequirement> witnesses() {
        return List.of();
    }

    /** A Fetch v16 answers in its own receipt; its error is the response judged here. */
    private static Optional<ActorWireReport.Response> fetched(Evidence evidence, Expected expected) {
        if (expected.kind() != ActorWireReport.Kind.PARTITION_READ) return Optional.empty();
        try {
            return evidence.workload(TopicIdFetchReport.class).receipts().stream().filter(r -> r.action().equals(expected.action().id())).findFirst()
                    .map(r -> new ActorWireReport.Response(r.action(), ActorWireReport.Kind.PARTITION_READ, List.of(r.error()), OptionalLong.empty()));
        } catch (AssertionEvidenceException none) {
            return Optional.empty();
        }
    }

    @Override
    public AssertionResult evaluate(Evidence evidence) {
        Optional<ActorWireReport> reported = Optional.empty();
        try { reported = Optional.of(evidence.workload(ActorWireReport.class)); } catch (AssertionEvidenceException none) { /* a plan of Fetch v16 requests reports only their own receipts */ }
        ActorWireReport report = reported.orElse(null);
        for (Expected expected : responses) {
            ActorWireReport.Response seen = Optional.ofNullable(report).flatMap(r -> r.find(expected.action())).filter(r -> r.kind() == expected.kind())
                    .or(() -> fetched(evidence, expected)).orElseThrow(() ->
                    new AssertionEvidenceException("the workload did not report the " + expected.kind() + " response of action " + expected.action()));
            String label = "action " + expected.action() + " (" + expected.kind() + ")";
            switch (expected.match()) {
                case EXACT -> {
                    if (!seen.errors().equals(expected.errors())) {
                        return AssertionResult.fail(name(), label + " received error " + seen.errors() + ", not the declared " + expected.errors());
                    }
                }
                case NONZERO -> {
                    if (seen.errors().get(0) == 0) {
                        return AssertionResult.fail(name(), label + " received success where a refusal was declared");
                    }
                }
                case ANY -> { }
            }
            if (expected.offset().isPresent() && !seen.offset().equals(expected.offset())) {
                return AssertionResult.fail(name(), label + " received offset " + (seen.offset().isPresent() ? seen.offset().getAsLong() : "none")
                        + ", not the declared " + expected.offset().getAsLong());
            }
        }
        for (Distinct d : distinct) {
            var later = report.find(d.later()).flatMap(ActorWireReport.Response::identity).orElseThrow(() ->
                    new AssertionEvidenceException("the workload did not report the identity issued to action " + d.later()));
            var earlier = report.find(d.earlier()).flatMap(ActorWireReport.Response::identity).orElseThrow(() ->
                    new AssertionEvidenceException("the workload did not report the identity issued to action " + d.earlier()));
            if (later.equals(earlier)) {
                return AssertionResult.fail(name(), "action " + d.later() + " obtained the identity of action " + d.earlier() + ", where a new one was declared");
            }
        }
        return AssertionResult.pass(name());
    }
}
