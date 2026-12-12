// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.List;
import java.util.Objects;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;

/**
 * What the definition requires of the outcome of each client operation that sends records (Produce, SeedRecord) or moves a transaction
 * (BeginTransaction, EndTransaction, AbandonTransaction), judged from the receipt the client reported for it. This is the judgment that is
 * distinct from admission: the receipt is admitted when it is structurally valid and attributable to the right actor, action and records,
 * and a failed acknowledgement or transition is an honest observation that is always admitted; whether the observed outcome satisfies the
 * experiment is decided here, by the outcome the definition states.
 *
 * <p>{@link Outcome#ACKNOWLEDGED} requires the operation to have done what it was asked: every record acknowledged by the broker, the
 * transaction begun, committed or aborted as the action says, the client disposed of; {@link Outcome#FAILED} requires every record, or the
 * transition, to have failed with an error the client saw, for an experiment whose point is a refusal. An abandonment is a disposal that is
 * always performed (the abort it attempts is an attempt, observed and never judged here), so it is only ever acknowledged. A violated
 * expectation is {@code Failed}; a receipt that was not reported is missing evidence ({@link AssertionEvidenceException}, never a pass).
 * The receipt is the client's claim: what the log shows is judged by the independent log assertions, and neither stands in for the other.
 */
public record ClientOperationOracle(List<Expected> operations) implements EvidenceAssertion, ActionReferences {
    /** The outcome an operation must have had. */
    public enum Outcome { ACKNOWLEDGED, FAILED }

    /** The outcome required of one send operation, by its action. */
    public record Expected(ActionRef action, Outcome outcome) {
        public Expected {
            Objects.requireNonNull(action, "action");
            Objects.requireNonNull(outcome, "outcome");
        }
    }

    public ClientOperationOracle {
        operations = List.copyOf(operations);
        if (operations.isEmpty() || operations.stream().map(Expected::action).distinct().count() != operations.size()) {
            throw new IllegalArgumentException("invalid client operation obligations");
        }
    }

    @Override public List<ActionRef> references() { return operations.stream().map(Expected::action).toList(); }

    @Override public String name() { return "required client operation outcomes"; }

    @Override public boolean requiresWorkload() { return true; }

    @Override public List<WitnessRequirement> witnesses() { return List.of(); }

    @Override
    public AssertionResult evaluate(Evidence evidence) {
        var report = evidence.workload(ClientOperationReport.class);
        for (var expected : operations) {
            var receipt = report.find(expected.action().id()).orElseThrow(() ->
                    new AssertionEvidenceException("the workload did not report the outcome of action " + expected.action()));
            boolean send = receipt instanceof ClientOperationReport.Produced || receipt instanceof ClientOperationReport.Seeded;
            var errors = receipt.errors();
            for (int i = 0; i < errors.size(); i++) {
                var error = errors.get(i);
                String unit = send ? "record " + (i + 1) + " of action " + expected.action() : "the " + describe(receipt) + " of action " + expected.action();
                if (expected.outcome() == Outcome.ACKNOWLEDGED && !error.isEmpty()) {
                    return AssertionResult.fail(name(), unit + " was required to " + (send ? "be acknowledged" : "complete") + ", but the client saw: " + error);
                }
                if (expected.outcome() == Outcome.FAILED && error.isEmpty()) {
                    return AssertionResult.fail(name(), unit + " was required to fail, but it " + (send ? "was acknowledged" : "completed"));
                }
            }
        }
        return AssertionResult.pass(name());
    }

    private static String describe(ClientOperationReport.Receipt receipt) {
        if (receipt instanceof ClientOperationReport.Began) return "beginning of the transaction";
        if (receipt instanceof ClientOperationReport.Ended ended) return ended.commit() ? "commit" : "abort";
        return "abandonment";
    }
}
