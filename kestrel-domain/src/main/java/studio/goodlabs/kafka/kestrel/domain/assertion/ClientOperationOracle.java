// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.List;
import java.util.Objects;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;

/**
 * What the definition requires of the outcome of each operation that sends records (Produce, SeedRecord), judged from the receipt the
 * client reported for it. This is the judgment that is distinct from admission: the receipt is admitted when it is structurally valid and
 * attributable to the right actor, action and records, and a failed acknowledgement is an honest observation that is always admitted;
 * whether the observed outcome satisfies the experiment is decided here, by the outcome the definition states.
 *
 * <p>{@link Outcome#ACKNOWLEDGED} requires every record of the operation to have been acknowledged by the broker; {@link Outcome#FAILED}
 * requires every record to have failed, for an experiment whose point is a failed send. A violated expectation is {@code Failed}; a receipt
 * that was not reported is missing evidence ({@link AssertionEvidenceException}, never a pass). The receipt is the client's claim: what the
 * log shows is judged by the independent log assertions, and neither stands in for the other.
 */
public record ClientOperationOracle(List<Expected> operations) implements EvidenceAssertion, ActionReferences {
    /** The outcome a send operation must have had. */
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
            List<ClientOperationReport.Ack> acks = receipt instanceof ClientOperationReport.Produced produced ? produced.acks()
                    : List.of(((ClientOperationReport.Seeded) receipt).ack());
            for (int i = 0; i < acks.size(); i++) {
                var ack = acks.get(i);
                if (expected.outcome() == Outcome.ACKNOWLEDGED && !ack.acknowledged()) {
                    return AssertionResult.fail(name(), "record " + (i + 1) + " of action " + expected.action()
                            + " was required to be acknowledged, but the client saw: " + ack.error());
                }
                if (expected.outcome() == Outcome.FAILED && ack.acknowledged()) {
                    return AssertionResult.fail(name(), "record " + (i + 1) + " of action " + expected.action()
                            + " was required to fail, but it was acknowledged");
                }
            }
        }
        return AssertionResult.pass(name());
    }
}
