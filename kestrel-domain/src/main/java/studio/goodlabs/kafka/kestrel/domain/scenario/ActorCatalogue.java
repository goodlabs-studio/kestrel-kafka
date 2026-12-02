// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.cluster.*;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/** Catalogue definitions expressed against the reusable actor vocabulary. */
final class ActorCatalogue {
    static final String COOPERATIVE="consumer.cooperative-member-churn";
    static final String LEAVE="consumer.explicit-member-leave";
    static final String PIPELINE="produce.held-head-pipeline";
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    private static final Fragment.Parameter GROUP=Fragment.Parameter.string("group","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders-group"));
    private ActorCatalogue() {}
    static boolean contains(String id,String revision) { return "1".equals(revision) && Set.of(COOPERATIVE,LEAVE,PIPELINE).contains(id); }
    static Catalogue.Entry instantiate(String id,Map<String,String> arguments) {
        var parameters=id.equals(PIPELINE)?List.of(TOPIC):List.of(TOPIC,GROUP);
        // Use the same typed parameter binder as the preceding catalogue revisions.
        var bound=bind(parameters,arguments);
        return id.equals(PIPELINE)?pipeline(parameters,bound):group(id,parameters,bound);
    }
    private static Map<String,String> bind(List<Fragment.Parameter> parameters, Map<String,String> arguments) {
        Map<String,String> bound=new LinkedHashMap<>();
        for(var p:parameters) {
            String v=arguments.getOrDefault(p.name(),p.defaultValue().orElseThrow());
            if(!p.pattern().orElseThrow().matcher(v).matches()) throw new IllegalArgumentException("invalid parameter " + p.name());
            bound.put(p.name(),v);
        }
        if(!bound.keySet().containsAll(arguments.keySet())) throw new IllegalArgumentException("unknown actor recipe parameter");
        return Map.copyOf(bound);
    }
    private static Catalogue.Entry group(String id,List<Fragment.Parameter> parameters,Map<String,String> args) {
        String topic=args.get("topic"), group=args.get("group"); boolean coop=id.equals(COOPERATIVE);
        var actors=List.of(Actor.producer("writer",1),Actor.consumer("first",group,coop),Actor.consumer("second",group,coop));
        List<Action> actions=new ArrayList<>(); List<Step> steps=new ArrayList<>(); List<Assertion> assertions=new ArrayList<>();
        steps.add(new Step.StartWorkload()); actions.add(new Open("writer")); actions.add(new Metadata("writer")); actions.add(new Open("first"));
        if(coop) {
            actions.add(assignment("first",2)); actions.add(send(new Fixed(0),"pre-0",new Fixed(1),"pre-1"));
            actions.add(values("first","pre-0","pre-1")); actions.add(new CheckRevocations("first",List.of()));
            at(actions,steps,"before-join",List.of(topology("routing-start",group)));
        }
        actions.add(new Open("second"));
        actions.add(new AwaitAssignment(List.of(new Assignment("first",1),new Assignment("second",1)),List.of(0,1),45000));
        // Capture the split before further traffic, so the no-rediscovery window starts at the split as in the source test.
        var split=new ArrayList<Step>(); if(!coop) split.add(topology("routing-start",group)); split.add(groupState("split",group));
        at(actions,steps,"split",split);
        if(coop) {
            actions.add(new BindPartition("second","moved")); actions.add(new BindPartition("first","kept"));
            actions.add(new CheckRevocations("first",List.of(List.of(new Bound("moved")))));
            actions.add(send(new Bound("moved"),"post-moved",new Bound("kept"),"post-kept"));
            actions.add(values("second","post-moved")); actions.add(values("first","post-kept"));
        }
        actions.add(new Close("second")); actions.add(assignment("first",2));
        if(coop) {
            actions.add(new CheckRevocations("first",List.of(List.of(new Bound("moved")))));
            actions.add(send(new Bound("moved"),"post-leave-moved",new Bound("kept"),"post-leave-kept"));
            actions.add(values("first","post-leave-moved","post-leave-kept"));
        } else {
            actions.add(send(new Fixed(0),"after-leave-0",new Fixed(1),"after-leave-1"));
            actions.add(values("first","after-leave-0","after-leave-1"));
        }
        at(actions,steps,"recovered",List.of(groupState("after",group),topology("routing-end",group)));
        actions.add(new Close("first")); actions.add(new Close("writer")); steps.add(new Step.AwaitWorkload());
        assertions.add(new GroupChurnOracle(group,topic,2,"routing-start","split","after","routing-end",!coop));
        String description=coop?"Cooperative member add/remove retains the unrevoked partition and the coordinator.":"Explicit LeaveGroup removes one member and the surviving member rejoins and consumes every partition on the same coordinator.";
        return entry(id,description,parameters,args,topic,group,2,steps,assertions,new ActorWorkload(topic,actors,actions));
    }
    private static Catalogue.Entry pipeline(List<Fragment.Parameter> parameters,Map<String,String> args) {
        String topic=args.get("topic"); var partition=new TopicPartition(topic,0); var hold=new RuleId("held-head");
        List<Step> steps=new ArrayList<>(); List<Action> actions=new ArrayList<>(); List<Assertion> assertions=new ArrayList<>();
        steps.add(new Step.StartWorkload()); actions.add(new Open("writer"));
        actions.add(new Produce("writer",List.of(new ActorWorkload.Record(new Fixed(0),"warm"))));
        at(actions,steps,"warm",List.of(offsets("warm",partition),new Step.Inject(new FaultRule(hold,
                RequestSelector.of(KafkaApiKey.of(0),topic,0,new Occurrence(1,OccurrenceScope.CLUSTER)),
                RequestPhase.BEFORE_SEND,new RuleAction.WithholdResponse()))));
        actions.add(new QueueProduce("writer",List.of(new ActorWorkload.Record(new Fixed(0),"b0"))));
        steps.add(new Step.AwaitHold(hold)); at(actions,steps,"head",List.of());
        List<ActorWorkload.Record> tail=new ArrayList<>(); for(int i=1;i<5;i++) tail.add(new ActorWorkload.Record(new Fixed(0),"b"+i));
        actions.add(new QueueProduce("writer",tail)); actions.add(new NoAcks("writer",2000));
        at(actions,steps,"queued",List.of(offsets("held",partition))); steps.add(new Step.ReleaseHold(hold));
        actions.add(new AwaitAcks("writer",30000));
        List<Catalogue.ExpectedRecord> readback=new ArrayList<>(); readback.add(new Catalogue.ExpectedRecord(0,0,null,"warm"));
        for(int i=0;i<5;i++) readback.add(new Catalogue.ExpectedRecord(0,i+1,null,"b"+i));
        actions.add(new Readback(readback));
        at(actions,steps,"acked",List.of(offsets("final",partition))); actions.add(new Close("writer")); steps.add(new Step.AwaitWorkload());
        steps.add(new Step.Witness("records",new StateRequest(new StateQuery.LogRead(partition,32,ReadIsolation.READ_UNCOMMITTED),ConsistencyGuarantee.UNORDERED),Step.WitnessTiming.AFTER_WORKLOAD));
        assertions.add(new FaultAppliedAssertion(hold,1));
        assertions.add(new StateInvariantOracle("only head applied while held, six durable records at end",List.of(
                new StateInvariant.EndOffset("warm",partition,Comparison.EXACTLY,1),new StateInvariant.EndOffset("held",partition,Comparison.EXACTLY,2),
                new StateInvariant.EndOffset("final",partition,Comparison.EXACTLY,6))));
        assertions.add(new PartitionRequestWindowOracle(KafkaApiKey.of(0),partition,"warm","final",1,5));
        List<StateValue.LogRecord> records=new ArrayList<>(); records.add(new StateValue.LogRecord(0,null,"warm".getBytes(StandardCharsets.UTF_8)));
        for(int i=0;i<5;i++) records.add(new StateValue.LogRecord(i+1,null,("b"+i).getBytes(StandardCharsets.UTF_8)));
        assertions.add(new ExactLogOracle("records",partition,0,6,records));
        return entry(PIPELINE,"A non-idempotent producer pipelines five records behind an applied held response, receives no early callback, then completes in send order.",parameters,args,topic,"",1,steps,assertions,
                new ActorWorkload(topic,List.of(Actor.producer("writer",5)),actions));
    }
    private static Catalogue.Entry entry(String id,String description,List<Fragment.Parameter> parameters,Map<String,String> args,String topic,String group,int partitions,
            List<Step> steps,List<Assertion> assertions,ActorWorkload workload) {
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,partitions)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(3));
        return new Catalogue.Entry(id,"1",description,scenario,parameters,args,topic,group,List.of(),List.of(description),false,Optional.empty(),Optional.of(workload));
    }
    private static void at(List<Action> actions,List<Step> steps,String name,List<Step> inside) {
        actions.add(new Checkpoint(name)); steps.add(new Step.AwaitWorkloadCheckpoint(name)); steps.addAll(inside); steps.add(new Step.ResumeWorkload(name));
    }
    private static AwaitAssignment assignment(String actor,int count) { return new AwaitAssignment(List.of(new Assignment(actor,count)),List.of(0,1),45000); }
    private static AwaitValues values(String actor,String... values) { return new AwaitValues(actor,List.of(values),30000); }
    private static Produce send(Partition first,String firstValue,Partition second,String secondValue) {
        return new Produce("writer",List.of(new ActorWorkload.Record(first,firstValue),new ActorWorkload.Record(second,secondValue)));
    }
    private static Step.Witness topology(String name,String group) { return witness(name,new StateQuery.Topology(Set.of(),Set.of(group))); }
    private static Step.Witness groupState(String name,String group) { return witness(name,new StateQuery.GroupState(group)); }
    private static Step.Witness offsets(String name,TopicPartition partition) { return witness(name,new StateQuery.PartitionOffsets(Set.of(partition))); }
    private static Step.Witness witness(String name,StateQuery query) { return new Step.Witness(name,new StateRequest(query,ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED); }
}
