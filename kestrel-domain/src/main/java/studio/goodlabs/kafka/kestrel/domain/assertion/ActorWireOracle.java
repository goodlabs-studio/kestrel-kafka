// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import java.util.List;
import java.util.Objects;
import java.util.OptionalLong;

/**
 * The exact-wire responses a typed actor plan declares, judged from what the client reports it received (#455). A
 * response the client did not report is never judged as received: the evidence is missing, not matching. Receipt shape
 * and attribution (action, kind, duplicates, error count, offset presence) are checked at admission, not here.
 */
public record ActorWireOracle(List<Expected> responses) implements EvidenceAssertion, ActionReferences {
    @Override public List<ActionRef> references(){return responses.stream().map(Expected::action).toList();}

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

    public ActorWireOracle {
        responses = List.copyOf(responses);
        if (responses.isEmpty() || responses.stream().map(Expected::action).distinct().count() != responses.size()) {
            throw new IllegalArgumentException("invalid wire response obligations");
        }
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

    @Override
    public AssertionResult evaluate(Evidence evidence) {
        ActorWireReport report = evidence.workload(ActorWireReport.class);
        for (Expected expected : responses) {
            ActorWireReport.Response seen = report.find(expected.action()).filter(r -> r.kind() == expected.kind()).orElseThrow(() ->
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
        return AssertionResult.pass(name());
    }
}
