// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.nio.charset.StandardCharsets;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.*;

/** Complete log content without guessing how many control records the broker wrote.
 * Required values appear exactly once and in order; declared optional values may occur once.
 * Deliberately distinct from ExactLogOracle, which also checks the precise offsets. */
public record LogValuesOracle(String witness,TopicPartition partition,List<String> required,Set<String> optionalValues,boolean unorderedRequired) implements EvidenceAssertion {
    public LogValuesOracle(String witness,TopicPartition partition,List<String> required,Set<String> optionalValues){this(witness,partition,required,optionalValues,false);}
    public LogValuesOracle {
        if(witness.isBlank()) throw new IllegalArgumentException("missing log witness");
        Objects.requireNonNull(partition); required=List.copyOf(required); optionalValues=Set.copyOf(optionalValues);
        if(new HashSet<>(required).size()!=required.size() || !Collections.disjoint(required,optionalValues)) throw new IllegalArgumentException("ambiguous expected values");
    }
    @Override public String name() { return "complete log values at "+witness; }
    @Override public List<WitnessRequirement> witnesses() { return List.of(WitnessRequirement.unordered(witness,"log")); }
    @Override public AssertionResult evaluate(Evidence evidence) {
        var snapshot=evidence.witness(witness);
        if(!(snapshot.query() instanceof StateQuery.LogRead read) || !partition.equals(read.partition()) || !(snapshot.answer() instanceof StateAnswer.Present p) || !(p.value() instanceof StateValue.LogValue log) || !log.complete() || log.records().size()>read.maxRecords()) throw new AssertionEvidenceException("no complete selected log witness");
        var seen=new HashSet<String>(); var observedRequired=new ArrayList<String>(); long offset=log.logStart()-1;
        for(var r:log.records()) {
            if(r.offset()<=offset||r.offset()>=log.end()) throw new AssertionEvidenceException("invalid log offsets"); offset=r.offset();
            if(r.key()!=null || r.value()==null) return AssertionResult.fail(name(),"unexpected key or null value");
            String v=new String(r.value(),StandardCharsets.UTF_8);
            if(!Arrays.equals(v.getBytes(StandardCharsets.UTF_8),r.value()) || !seen.add(v)) return AssertionResult.fail(name(),"invalid or duplicate value");
            if(required.contains(v)) observedRequired.add(v); else if(!optionalValues.contains(v)) return AssertionResult.fail(name(),"unexpected value "+v);
        }
        return (unorderedRequired?new HashSet<>(observedRequired).equals(new HashSet<>(required)):observedRequired.equals(required))?AssertionResult.pass(name()):AssertionResult.fail(name(),"required values differ: "+observedRequired);
    }
}
