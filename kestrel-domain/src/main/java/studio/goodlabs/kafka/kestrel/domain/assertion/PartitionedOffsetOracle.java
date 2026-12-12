// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.List;
import java.util.Objects;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.kafka.PartitionOffsetResult;

/**
 * The per-partition answers a multi-partition OffsetCommit or OffsetFetch must have been given, as the client reports them: each partition's own error
 * code and committed offset (or none). A partition the client does not report, or reports differently, fails; a request it does not report is invalid.
 * The backend's own state is judged by the independent witnesses of the recipe, never by this claim.
 */
public record PartitionedOffsetOracle(String actor, ActionRef action, List<PartitionOffsetResult> expected) implements EvidenceAssertion, ActionReferences {
    public PartitionedOffsetOracle {
        Objects.requireNonNull(action, "action");
        expected = List.copyOf(expected);
        if (actor.isBlank() || expected.isEmpty() || expected.size() > 64 || expected.stream().map(PartitionOffsetResult::partition).distinct().count() != expected.size())
            throw new IllegalArgumentException("invalid partitioned offset obligation");
    }

    @Override public List<ActionRef> references() { return List.of(action); }
    @Override public String name() { return "partition offsets " + actor + "/" + action; }
    @Override public boolean requiresWorkload() { return true; }
    @Override public List<WitnessRequirement> witnesses() { return List.of(); }

    @Override public AssertionResult evaluate(Evidence evidence) {
        var receipt = evidence.workload(PartitionedOffsetReport.class).receipt(actor, action);
        return receipt.results().equals(expected) ? AssertionResult.pass(name())
                : AssertionResult.fail(name(), "the client's per-partition answers " + receipt.results() + " differ from the declared " + expected);
    }
}
