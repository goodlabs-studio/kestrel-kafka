// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.*;
/** One actual client resolution selects one common verdict across every declared partition and optional group offset. */
public record TransactionResolutionOracle(String actor,ActionRef action,List<Log> logs,Optional<Offset> offset) implements EvidenceAssertion, ActionReferences {
    @Override public List<ActionRef> references(){var all=new ArrayList<ActionRef>();all.add(action);logs.forEach(l->all.add(l.read()));return List.copyOf(all);}
    public record Log(String witness,ActionRef read,TopicPartition partition,List<String> committed,List<String> uncommitted){public Log{Objects.requireNonNull(partition);Objects.requireNonNull(read);committed=List.copyOf(committed);uncommitted=List.copyOf(uncommitted);if(witness.isBlank() || new HashSet<>(committed).size()!=committed.size() || new HashSet<>(uncommitted).size()!=uncommitted.size())throw new IllegalArgumentException("invalid branch log");}}
    public record Offset(String witness,String group,TopicPartition partition,long committedOffset){public Offset{Objects.requireNonNull(partition);if(witness.isBlank() || group.isBlank() || committedOffset<1)throw new IllegalArgumentException("invalid branch offset");}}
    public TransactionResolutionOracle{logs=List.copyOf(logs);Objects.requireNonNull(offset);if(actor.isBlank() || logs.isEmpty() || logs.stream().map(Log::witness).distinct().count()!=logs.size() || offset.isPresent() && logs.stream().map(Log::witness).toList().contains(offset.get().witness()))throw new IllegalArgumentException("invalid resolution oracle");}
    @Override public String name(){return "transaction resolution "+actor+"/"+action+" "+logs.get(0).witness();}
    @Override public boolean requiresWorkload(){return true;}
    @Override public List<WitnessRequirement> witnesses(){var w=new ArrayList<WitnessRequirement>();for(var log:logs)w.add(WitnessRequirement.unordered(log.witness(),"log"));offset.ifPresent(o->w.add(WitnessRequirement.unordered(o.witness(),"committed-offsets")));return List.copyOf(w);}
    @Override public AssertionResult evaluate(Evidence e){var report=e.workload(TransactionResolutionReport.class);boolean committed=report.receipt(actor,action).committed();
        for(var log:logs){var snapshot=e.witness(log.witness());if(!(snapshot.query() instanceof StateQuery.LogRead q) || q.isolation()!=ReadIsolation.READ_COMMITTED)throw new AssertionEvidenceException("resolution requires read-committed log");var expected=committed?log.committed():log.uncommitted();var result=new LogValuesOracle(log.witness(),log.partition(),expected,Set.of()).evaluate(e);if(!result.passed())return AssertionResult.fail(name(),"independent log disagrees with resolution: "+log.witness());var read=e.workload(ActorReadReport.class).find(log.read()).orElseThrow(()->new AssertionEvidenceException("the workload did not report the window read "+log.read()));if(read.isolation()!=ReadIsolation.READ_COMMITTED || read.records().stream().anyMatch(r->!r.topic().equals(log.partition().topic()) || r.partition()!=log.partition().partition() || r.value()==null))throw new AssertionEvidenceException("wrong client read scope");if(!read.records().stream().map(ActorReadReport.ObservedRecord::value).toList().equals(expected))return AssertionResult.fail(name(),"client read disagrees with resolution: "+log.witness());}
        if(offset.isPresent()){var o=offset.get();var s=e.witness(o.witness());if(!(s.query() instanceof StateQuery.CommittedOffsets q) || !q.group().equals(o.group()) || !q.partitions().contains(o.partition()) || !(s.answer() instanceof StateAnswer.Present p) || !(p.value() instanceof StateValue.CommittedOffsetsValue v))throw new AssertionEvidenceException("missing scoped committed-offset witness");var actual=v.offsets().get(o.partition());if(committed?!Objects.equals(actual,o.committedOffset()):actual!=null && actual!=0)return AssertionResult.fail(name(),"group offset disagrees with resolution");}
        return AssertionResult.pass(name());
    }
}
