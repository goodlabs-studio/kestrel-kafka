// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.capability.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
/** Actual observed API versions in an isolated workload window must be within the selected target's advertised range. */
public record NegotiatedVersionsOracle(String actor,ActionRef action,String before,String after,int api,int minimumHighest) implements EvidenceAssertion, ActionReferences {
    @Override public List<ActionRef> references(){return List.of(action);}
    public NegotiatedVersionsOracle{if(actor.isBlank()||before.isBlank()||after.isBlank()||before.equals(after)||api<0||api>Short.MAX_VALUE||minimumHighest<0||minimumHighest>Short.MAX_VALUE)throw new IllegalArgumentException("invalid negotiation oracle");}
    @Override public String name(){return "negotiated API "+api+" "+before+".."+after;}
    @Override public boolean requiresWorkload(){return true;}
    @Override public List<WitnessRequirement> witnesses(){return List.of(before,after).stream().map(n->new WitnessRequirement(n,"partition-offsets",ConsistencyGuarantee.AT_LEAST_FRONTIER)).toList();}
    @Override public Set<CapabilityRequirement> requires(){var caps=new HashSet<>(EvidenceAssertion.super.requires());caps.add(new CapabilityRequirement(ObservationCapabilities.REQUEST_OBSERVED));return Set.copyOf(caps);}
    @Override public AssertionResult evaluate(Evidence e){
        var range=e.workload(ApiVersionReport.class).probe(actor,action).ranges().stream().filter(r->r.api()==api).findFirst().orElseThrow(()->new AssertionEvidenceException("missing advertised API range"));
        long lo=e.witness(before).frontier().orElseThrow(),hi=e.witness(after).frontier().orElseThrow();if(lo>=hi||hi>e.trace().size())throw new AssertionEvidenceException("invalid negotiation window");
        var versions=e.trace().stream().filter(x->x instanceof ScenarioEvent.RequestObserved r&&r.sequence()>lo&&r.sequence()<=hi&&r.api().value()==api).map(x->(int)((ScenarioEvent.RequestObserved)x).version()).toList();
        if(versions.isEmpty()||versions.stream().anyMatch(v->v<range.minimum()||v>range.maximum())||Collections.max(versions)<minimumHighest)return AssertionResult.fail(name(),"actual versions "+versions+" outside advertised range or below required highest "+minimumHighest);
        return AssertionResult.pass(name());
    }
}
