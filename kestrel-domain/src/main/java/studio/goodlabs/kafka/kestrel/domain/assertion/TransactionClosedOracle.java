// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
/** An explicitly aborted transaction has no remaining open state. */
public record TransactionClosedOracle(String witness,String transactionalId) implements EvidenceAssertion {
    public TransactionClosedOracle{if(witness.isBlank() || transactionalId.isBlank())throw new IllegalArgumentException("missing transaction state scope");}
    @Override public String name(){return "aborted transaction closed "+transactionalId;}
    @Override public List<WitnessRequirement> witnesses(){return List.of(WitnessRequirement.unordered(witness,"transaction-state"));}
    @Override public AssertionResult evaluate(Evidence e){var s=e.witness(witness);if(!(s.query() instanceof StateQuery.TransactionState q) || !q.transactionalId().equals(transactionalId) || !(s.answer() instanceof StateAnswer.Present p) || !(p.value() instanceof StateValue.TransactionStateValue t) || !t.transactionalId().equals(transactionalId) || !t.exists())throw new AssertionEvidenceException("missing transaction state");return Set.of("Empty","CompleteAbort").contains(t.state()) && t.startMs().isEmpty() && t.partitions().isEmpty()?AssertionResult.pass(name()):AssertionResult.fail(name(),"transaction still active or wrong terminal state: "+t.state());}
}
