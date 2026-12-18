// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import java.util.*;
/** Compare each actual named Metadata and native Produce verdict, never treating a missing entity as success. */
public record ScopedTopicOracle(String actor,ActionRef action,Map<String,Integer> expected) implements EvidenceAssertion, ActionReferences {
    @Override public List<ActionRef> references(){return List.of(action);}
    public ScopedTopicOracle {Objects.requireNonNull(actor);expected=ScopedTopicReport.checked(expected);if(actor.isBlank())throw new IllegalArgumentException("invalid scoped topic oracle");}
    @Override public String name(){return "scoped topic verdicts "+actor+"/"+action;}
    @Override public boolean requiresWorkload(){return true;}
    @Override public List<WitnessRequirement> witnesses(){return List.of();}
    @Override public AssertionResult evaluate(Evidence e){var receipt=e.workload(ScopedTopicReport.class).receipt(actor,action);return expected.equals(receipt.metadata())&&expected.equals(receipt.produce())?AssertionResult.pass(name()):AssertionResult.fail(name(),"Metadata or native Produce verdicts differ: "+receipt);}
}
