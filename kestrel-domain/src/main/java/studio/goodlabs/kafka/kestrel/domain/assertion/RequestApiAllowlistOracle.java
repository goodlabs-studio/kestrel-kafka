// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.capability.*;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;

/** Fail on every request outside an explicit API allowlist in a complete, bounded trace window. */
public record RequestApiAllowlistOracle(String after, String through, List<KafkaApiKey> allowed) implements EvidenceAssertion {
    public RequestApiAllowlistOracle {
        allowed=List.copyOf(allowed);
        if(after.isBlank() || through.isBlank() || after.equals(through) || allowed.size()>64 || new HashSet<>(allowed).size()!=allowed.size())throw new IllegalArgumentException("invalid request allowlist window");
        allowed=allowed.stream().sorted(Comparator.comparingInt(KafkaApiKey::value)).toList();
    }
    @Override public String name(){return "request API allowlist after "+after+" through "+through;}
    @Override public List<WitnessRequirement> witnesses(){return List.of(new WitnessRequirement(after,"partition-offsets",ConsistencyGuarantee.AT_LEAST_FRONTIER),new WitnessRequirement(through,"partition-offsets",ConsistencyGuarantee.AT_LEAST_FRONTIER));}
    @Override public Set<CapabilityRequirement> requires(){var caps=new HashSet<>(EvidenceAssertion.super.requires());caps.add(new CapabilityRequirement(ObservationCapabilities.REQUEST_OBSERVED));return Set.copyOf(caps);}
    @Override public AssertionResult evaluate(Evidence e){
        long start=e.witness(after).frontier().orElseThrow(()->new AssertionEvidenceException("missing opening frontier"));
        long end=e.witness(through).frontier().orElseThrow(()->new AssertionEvidenceException("missing closing frontier"));
        if(start<0 || end<start || end>e.trace().size())throw new AssertionEvidenceException("invalid request allowlist frontier");
        for(var event:e.trace())if(event instanceof ScenarioEvent.RequestObserved r && r.sequence()>start && r.sequence()<=end && !allowed.contains(r.api()))return AssertionResult.fail(name(),"unexpected request API "+r.api().value()+" at "+r.sequence());
        return AssertionResult.pass(name());
    }
}
