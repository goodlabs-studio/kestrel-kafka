// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import java.util.List;
import studio.goodlabs.kafka.kestrel.domain.state.*;
/** A refused connection must be independently witnessed; a requested outage is not proof. */
public record ConnectionRejectionOracle(String before,String after,int broker,long minimum) implements EvidenceAssertion {
    public ConnectionRejectionOracle {if(before==null || after==null || before.isBlank() || after.isBlank() || before.equals(after) || broker<0 || minimum<1)throw new IllegalArgumentException("invalid rejection expectation");}
    @Override public String name(){return "broker "+broker+" connection refusals between "+before+" and "+after;}
    @Override public List<WitnessRequirement> witnesses(){return List.of(before,after).stream().map(n->new WitnessRequirement(n,"connection-stats",ConsistencyGuarantee.AT_LEAST_FRONTIER)).toList();}
    @Override public AssertionResult evaluate(Evidence e){
        long delta;
        try{delta=ConnectionRejectionEvidence.delta(e.witness(before),e.witness(after),broker);}catch(IllegalArgumentException ex){throw new AssertionEvidenceException(ex.getMessage());}
        return delta>=minimum?AssertionResult.pass(name()):AssertionResult.fail(name(),"only "+delta+" refused connections, expected at least "+minimum);
    }
}
