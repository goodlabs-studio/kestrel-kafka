// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Invariants over authoritative state (D7-13): counts, offsets and identities as witnesses show them, and transitions
 * between two witnesses that are placed against each other by a frontier. It reads only the witnesses its invariants name
 * and declares each with the weakest ordering any invariant needs of it, so the runner refuses to evaluate it before a
 * witness is missing, unsupported, unavailable, of another kind or too weakly ordered. It fails closed: an invariant that
 * cannot decide on what the witnesses show ends the run {@code Invalid}, and every violation is reported, not the first.
 */
public final class StateInvariantOracle implements EvidenceAssertion {

    private final String name;
    private final List<StateInvariant> invariants;
    private final List<WitnessRequirement> witnesses;

    public StateInvariantOracle(String name, List<StateInvariant> invariants) {
        this.name = Objects.requireNonNull(name, "name");
        this.invariants = List.copyOf(invariants);
        if (name.isBlank()) {
            throw new IllegalArgumentException("an oracle has a name");
        }
        if (this.invariants.isEmpty()) {
            throw new IllegalArgumentException("a state invariant oracle with no invariant proves nothing");
        }
        // One name is one witness: the strongest ordering any invariant asks of it, and one kind.
        Map<String, WitnessRequirement> merged = new LinkedHashMap<>();
        for (StateInvariant invariant : this.invariants) {
            for (WitnessRequirement need : invariant.requirements()) {
                merged.merge(need.name(), need, (a, b) -> {
                    if (!a.kind().equals(b.kind())) {
                        throw new IllegalArgumentException("witness " + a.name() + " is read as a " + a.kind() + " and as a " + b.kind());
                    }
                    return a.minimum().satisfies(b.minimum()) ? a : b;
                });
            }
        }
        this.witnesses = List.copyOf(merged.values());
    }

    public List<StateInvariant> invariants() { return invariants; }

    @Override
    public String name() {
        return name;
    }

    @Override
    public List<WitnessRequirement> witnesses() {
        return witnesses;
    }

    /** What every assertion over witnesses needs, and what each invariant needs of the backend beyond reading its witnesses. */
    @Override
    public java.util.Set<studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement> requires() {
        var required = new java.util.LinkedHashSet<>(EvidenceAssertion.super.requires());
        invariants.forEach(invariant -> required.addAll(invariant.capabilities()));
        return java.util.Set.copyOf(required);
    }

    @Override
    public AssertionResult evaluate(Evidence evidence) {
        List<String> violations = new ArrayList<>();
        for (StateInvariant invariant : invariants) {
            Optional<String> violation = invariant.violation(evidence);
            violation.ifPresent(violations::add);
        }
        return violations.isEmpty()
                ? AssertionResult.pass(name)
                : AssertionResult.fail(name, violations.size() + " invariant(s) violated: " + violations);
    }

    /** Value equality: two oracles with the same parameters make the same judgement. */
    @Override public boolean equals(Object other) {
        return other instanceof StateInvariantOracle that && java.util.Objects.equals(name, that.name) && java.util.Objects.equals(invariants, that.invariants) && java.util.Objects.equals(witnesses, that.witnesses);
    }

    @Override public int hashCode() { return java.util.Objects.hash(name, invariants, witnesses); }
}
