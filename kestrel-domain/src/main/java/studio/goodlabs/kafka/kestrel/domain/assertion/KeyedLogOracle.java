// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.assertion;
import java.nio.charset.StandardCharsets;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;
/** Corroborates actual dynamic native partitioner results with independent complete keyed logs. */
public record KeyedLogOracle(String actor,List<Integer> produceOrdinals,String topic,List<String> logWitnesses) implements EvidenceAssertion {
    public KeyedLogOracle{produceOrdinals=List.copyOf(produceOrdinals);logWitnesses=List.copyOf(logWitnesses);if(actor.isBlank() || topic.isBlank() || produceOrdinals.isEmpty() || produceOrdinals.stream().anyMatch(i->i<1 || i>256) || new HashSet<>(produceOrdinals).size()!=produceOrdinals.size() || logWitnesses.isEmpty() || logWitnesses.size()>256 || logWitnesses.stream().anyMatch(String::isBlank) || new HashSet<>(logWitnesses).size()!=logWitnesses.size())throw new IllegalArgumentException("invalid keyed log assertion");}
    @Override public String name(){return "exact key-routed durable records for "+topic;}
    @Override public boolean requiresWorkload(){return true;}
    @Override public List<WitnessRequirement> witnesses(){return logWitnesses.stream().map(n->WitnessRequirement.unordered(n,"log")).toList();}
    @Override public AssertionResult evaluate(Evidence evidence){
        var report=evidence.workload(KeyedBatchReport.class);var byPartition=new HashMap<Integer,List<StateValue.LogRecord>>();
        for(int ordinal:produceOrdinals)for(var r:report.receipt(actor,ordinal).records()){
            if(r.partition()>=logWitnesses.size())return AssertionResult.fail(name(),"acknowledged record outside witnessed partitions");
            var list=byPartition.computeIfAbsent(r.partition(),k->new ArrayList<>());if(r.offset()!=list.size())return AssertionResult.fail(name(),"non-contiguous or duplicate acknowledgement");
            list.add(new StateValue.LogRecord(r.offset(),r.key().getBytes(StandardCharsets.UTF_8),r.value().getBytes(StandardCharsets.UTF_8)));
        }
        for(int p=0;p<logWitnesses.size();p++){var records=byPartition.getOrDefault(p,List.of());var verdict=new ExactLogOracle(logWitnesses.get(p),new TopicPartition(topic,p),0,records.size(),records).evaluate(evidence);if(!verdict.passed())return AssertionResult.fail(name(),verdict.toString());}
        return AssertionResult.pass(name());
    }
}
