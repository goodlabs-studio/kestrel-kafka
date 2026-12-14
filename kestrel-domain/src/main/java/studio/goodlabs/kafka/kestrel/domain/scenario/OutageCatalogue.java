// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import java.time.Duration;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.cluster.*;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
final class OutageCatalogue {
    static final String CRASH="produce.crash-after-apply-election";
    static final String DOWN="produce.leader-outage-bootstrap-up";
    static final String MIXED="produce.mixed-topic-outcomes";
    static final String THROTTLE="client.throttle-response-and-recovery";
    static final String ABANDON="fetch.abandoned-native-poll";
    static final String ACKS="produce.acknowledgment-modes";
    static final List<String> IDS=List.of(CRASH,DOWN,MIXED,THROTTLE,ABANDON,ACKS);
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    private final String topic; private final TopicPartition p; private final List<Actor> actors=new ArrayList<>();private final List<Action> actions=new ArrayList<>();private final List<Step> steps=new ArrayList<>();private final List<Assertion> assertions=new ArrayList<>(); private final ActionAnswers answers=new ActionAnswers();
    private final ReadExpectations reads=new ReadExpectations();
    private OutageCatalogue(String topic){this.topic=topic;p=new TopicPartition(topic,0);}
    static Catalogue.Entry instantiate(String id,String revision,Map<String,String> args){return new OutageCatalogue(Fragment.binding(List.of(TOPIC),args).apply("${topic}")).build(id,revision);}
    private Catalogue.Entry build(String id,String revision){
        if(id.equals(ACKS))return acks();
        if(id.equals(ABANDON))return abandoned();
        if(id.equals(THROTTLE))return throttle();
        if(id.equals(MIXED))return mixed();
        if(id.equals(DOWN))return down();
        if(!id.equals(CRASH))throw new IllegalArgumentException("unknown outage definition");
        var hold=new RuleId("applied-answer");
        actors.add(Actor.idempotentProducer("writer"));actors.add(Actor.subscribedConsumer("reader"));
        steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(p,new BrokerId(1))));steps.add(new Step.StartWorkload());
        actions.add(new Open("writer"));actions.add(new Open("reader"));actions.add(new Produce("writer",List.of(record("before")),45000));actions.add(new PollRecords("reader",1,45000));answers.delivered(ActionRef.generated(actions.size()),List.of(ActionAnswers.at(0,0,"before")));
        at("arm",true,topology("before"),new Step.Inject(new FaultRule(hold,RequestSelector.of(KafkaApiKey.of(0),topic,0,new Occurrence(1,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_SEND,new RuleAction.WithholdResponse())));
        actions.add(new QueueProduce("writer",List.of(record("ambiguous"))));
        at("applied",true,new Step.AwaitHold(hold,Optional.of(Duration.ofSeconds(30))),offset("applied"),stats("before-crash"));
        actions.add(new NoAcks("writer",100));answers.noCompletion(ActionRef.generated(actions.size()));
        at("crash",true,new Step.Mutate(new ClusterMutation.SetBrokerAvailability(new BrokerId(1),BrokerAvailability.CRASHED),Step.MutationTiming.DURING_WORKLOAD),new Step.ReleaseHold(hold),new Step.AwaitConnectionRejection("refused","before-crash",1,1,Duration.ofSeconds(30)),offset("before-election"));
        actions.add(new NoAcks("writer",100));answers.noCompletion(ActionRef.generated(actions.size()));
        at("elect",true,new Step.Mutate(new ClusterMutation.MoveLeader(p,new BrokerId(0)),Step.MutationTiming.DURING_WORKLOAD),topology("elected"));
        actions.add(new AwaitAcks("writer",90000));answers.allAcknowledged(ActionRef.generated(actions.size()));actions.add(new PollRecords("reader",1,false,true,60000));answers.delivered(ActionRef.generated(actions.size()),List.of(ActionAnswers.at(0,1,"ambiguous")),ActionAnswerOracle.PollErrors.ANY);
        at("recovered",true,topology("recovered"),offset("end"),new Step.Witness("log",StateRequest.unordered(new StateQuery.LogRead(p,3,ReadIsolation.READ_UNCOMMITTED)),Step.WitnessTiming.WHEN_REACHED),new Step.Mutate(new ClusterMutation.SetBrokerAvailability(new BrokerId(1),BrokerAvailability.AVAILABLE),Step.MutationTiming.DURING_WORKLOAD));
        actions.add(new Close("reader"));actions.add(new Close("writer"));steps.add(new Step.AwaitWorkload());
        assertions.add(new ConnectionRejectionOracle("before-crash","refused",1,1));assertions.add(new FaultResultOracle(hold,KafkaApiKey.of(0),RequestPhase.BEFORE_SEND,Optional.empty(),OptionalInt.empty()));
        assertions.add(new TopologyRecoveryOracle(p,Optional.empty(),"before","elected","recovered"));
        assertions.add(new StateInvariantOracle("applied before crash and no second append",List.of(new StateInvariant.EndOffset("applied",p,Comparison.EXACTLY,2),new StateInvariant.EndOffset("before-election",p,Comparison.EXACTLY,2),new StateInvariant.EndOffset("end",p,Comparison.EXACTLY,2))));
        assertions.add(new LogValuesOracle("log",p,List.of("before","ambiguous"),Set.of()));
        String description="An actual applied idempotent Produce answer is held and lost on leader crash. While the old leader remains unavailable, a new connection is refused and the native operation remains outstanding. Election then allows the same producer to acknowledge and the same consumer to read the record; independent log and topology prove exact once.";
        reads.oracle(topic).ifPresent(assertions::add);
        answers.oracle().ifPresent(assertions::add);
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(6));return new Catalogue.Entry(id,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(PlanBuilder.generated(topic,actors,actions)));
    }
    /** Revision 2. Revision 1 waited for each written value with a fixed twenty-second window; it is retired (see the catalogue revision lifecycle in remote-catalogue.md). */
    static final String ACKS_REVISION="2";
    private Catalogue.Entry acks(){
        actors.add(Actor.wire("wire"));actors.add(Actor.wire("fresh"));steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(p,new BrokerId(0))));steps.add(new Step.StartWorkload());actions.add(new Open("wire"));actions.add(new WireConnect("wire",0,20000));at("initial",false,offset("initial"));
        var values=new ArrayList<String>();String prev="initial";int n=0;
        for(int acks:List.of(1,0,-1)){
            String value="acks-"+acks;values.add(value);actions.add(new WireAcksProduce("wire",0,7,acks,value,false,20000));int ordinal=actions.size();String next="healthy-"+(++n);
            // Wait for actual data visibility before advancing, including the response-less write.
            var expected=new ArrayList<Catalogue.ExpectedRecord>();for(int i=0;i<values.size();i++)expected.add(new Catalogue.ExpectedRecord(0,i,null,values.get(i)));actions.add(new Readback(ReadIsolation.READ_UNCOMMITTED,ActorWorkload.ReadExtent.of(expected)));reads.readback(ActionRef.generated(actions.size()),ReadIsolation.READ_UNCOMMITTED,expected);
            at(next,false,offset(next));
            assertions.add(new WireAcksOracle("wire",ActionRef.generated(ordinal),prev,next,p,0,7,acks,false));assertions.add(new StateInvariantOracle("extent "+next,List.of(new StateInvariant.EndOffset(next,p,Comparison.EXACTLY,n))));prev=next;
        }
        at("outage",false,new Step.Witness("prior-refusal",ConnectionRejectionEvidence.request(0),Step.WitnessTiming.WHEN_REACHED),offset("outage"),new Step.Mutate(new ClusterMutation.SetBrokerAvailability(new BrokerId(0),BrokerAvailability.UNAVAILABLE)));
        actions.add(new WireAcksProduce("wire",0,7,1,"while-down",true,15000));int refused=actions.size();
        at("restore",false,new Step.Witness("refusal",ConnectionRejectionEvidence.request(0),Step.WitnessTiming.WHEN_REACHED),offset("down"),new Step.Mutate(new ClusterMutation.SetBrokerAvailability(new BrokerId(0),BrokerAvailability.AVAILABLE)));
        assertions.add(new ConnectionRejectionOracle("prior-refusal","refusal",0,1));assertions.add(new WireAcksOracle("wire",ActionRef.generated(refused),"outage","down",p,0,7,1,true));assertions.add(new StateInvariantOracle("no append during outage",List.of(new StateInvariant.EndOffset("down",p,Comparison.EXACTLY,3))));
        actions.add(new Close("wire"));actions.add(new Open("fresh"));actions.add(new WireAcksProduce("fresh",0,7,1,"after-recovery",true,45000));int recovered=actions.size();actions.add(new Close("fresh"));values.add("after-recovery");actions.add(new ReadValuesWindow(0,ReadIsolation.READ_UNCOMMITTED,20000,"final-log"));reads.agreesWithLog(ActionRef.generated(actions.size()),ReadIsolation.READ_UNCOMMITTED,"",0,"final-log");at("final",false,offset("end"),new Step.Witness("final-log",StateRequest.unordered(new StateQuery.LogRead(p,8,ReadIsolation.READ_UNCOMMITTED)),Step.WitnessTiming.WHEN_REACHED));steps.add(new Step.AwaitWorkload());
        assertions.add(new WireAcksOracle("fresh",ActionRef.generated(recovered),"down","end",p,0,7,1,false));assertions.add(new StateInvariantOracle("only four applied writes",List.of(new StateInvariant.EndOffset("end",p,Comparison.EXACTLY,4))));assertions.add(new LogValuesOracle("final-log",p,List.copyOf(values),Set.of()));
        String description="Exact Produce v7 with acks 1, 0 and -1 on the same socket retains each mode and only acknowledged modes receive a response. A fresh unhandshaken attempt during actual leader refusal cannot acknowledge or append; recovery uses a fresh bootstrap connection and the durable log excludes the refused write."
                +" Revision 2 waits for each written value to become visible with an independent read that ends when the expected prefix has been read, instead of a fixed twenty-second window; every acknowledgment, extent and log obligation of revision 1 is unchanged.";
        reads.oracle(topic).ifPresent(assertions::add);
        var scenario=new Scenario(ACKS,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(6));return new Catalogue.Entry(ACKS,ACKS_REVISION,description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(PlanBuilder.generated(topic,actors,actions)));
    }
    private Catalogue.Entry abandoned(){
        var parked=new RuleId("first-parked-fetch");
        actors.add(Actor.subscribedConsumer("abandoned"));actors.add(Actor.producer("writer",1));actors.add(Actor.subscribedConsumer("fresh"));
        steps.add(new Step.PrepareObservation(parked,RequestSelector.of(KafkaApiKey.of(1),topic,0,new Occurrence(1,OccurrenceScope.CLUSTER))));steps.add(new Step.StartWorkload());
        at("resource-baseline",false,offset("before"));actions.add(new OpenAbandonablePoll("abandoned",30000));
        at("parked",true,new Step.AwaitObservation(parked,Optional.of(Duration.ofSeconds(30))),offset("parked"));
        actions.add(new ResetAbandonablePoll("abandoned",15000));at("resource-released",false,offset("released"));
        actions.add(new Open("writer"));actions.add(new Produce("writer",List.of(record("after-abandon")),45000));actions.add(new Close("writer"));
        actions.add(new Open("fresh"));actions.add(new PollRecords("fresh",1,45000));answers.delivered(ActionRef.generated(actions.size()),List.of(ActionAnswers.at(0,0,"after-abandon")));actions.add(new Close("fresh"));
        steps.add(new Step.AwaitWorkload());steps.add(new Step.Witness("final",new StateRequest(new StateQuery.PartitionOffsets(Set.of(p)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.AFTER_WORKLOAD));steps.add(new Step.Witness("log",StateRequest.unordered(new StateQuery.LogRead(p,2,ReadIsolation.READ_UNCOMMITTED)),Step.WitnessTiming.AFTER_WORKLOAD));
        assertions.add(new CountOracle(KafkaApiKey.of(1),CountOracle.Target.REQUESTS,Comparison.AT_LEAST,1,"before","parked").onPartition(p));assertions.add(new CountOracle(KafkaApiKey.of(1),CountOracle.Target.REQUESTS,Comparison.AT_LEAST,1,"released","final").onPartition(p));
        assertions.add(new StateInvariantOracle("empty until abandoned client releases",List.of(new StateInvariant.EndOffset("before",p,Comparison.EXACTLY,0),new StateInvariant.EndOffset("parked",p,Comparison.EXACTLY,0),new StateInvariant.EndOffset("released",p,Comparison.EXACTLY,0),new StateInvariant.EndOffset("final",p,Comparison.EXACTLY,1))));assertions.add(new LogValuesOracle("log",p,List.of("after-abandon"),Set.of()));
        String description="Observe an admitted Fetch on an empty topic while a single native poll is pending, reset its actual client sockets, close and join it, and verify resource release through an external slot. A fresh native consumer then reads exactly the new record.";
        answers.oracle().ifPresent(assertions::add);
        var scenario=new Scenario(ABANDON,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(5));return new Catalogue.Entry(ABANDON,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(PlanBuilder.generated(topic,actors,actions,List.of("resource-baseline","resource-released"))));
    }
    private Catalogue.Entry down(){
        actors.add(Actor.producer("writer",1));actors.add(Actor.wire("probe"));
        steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(p,new BrokerId(1))));steps.add(new Step.StartWorkload());
        actions.add(new Open("writer"));actions.add(new Open("probe"));actions.add(new Produce("writer",List.of(record("before")),45000));
        at("outage",false,stats("before-refusal"),offset("before-outage"),new Step.Mutate(new ClusterMutation.SetBrokerAvailability(new BrokerId(1),BrokerAvailability.UNAVAILABLE)));
        actions.add(new WireMetadata("probe",topic,9,10000,false,true));answers.metadata(ActionRef.generated(actions.size()),0,List.of(new ActionAnswerOracle.MetadataPartition(0,0,OptionalInt.of(1),List.of(),List.of())),List.of());actions.add(new Close("probe"));
        actions.add(new ProduceAttempt("writer",record("during-outage"),8000,0,topic));answers.outcome(ActionRef.generated(actions.size()),ActionAnswerOracle.AttemptOutcome.FAILURE,Set.of());
        at("restore",false,stats("after-refusal"),offset("after-outage"),new Step.Mutate(new ClusterMutation.SetBrokerAvailability(new BrokerId(1),BrokerAvailability.AVAILABLE)));
        actions.add(new ProduceAttempt("writer",record("after-recovery"),20000,60000,topic));answers.outcome(ActionRef.generated(actions.size()),ActionAnswerOracle.AttemptOutcome.SUCCESS,Set.of());
        actions.add(new Close("writer"));steps.add(new Step.AwaitWorkload());steps.add(new Step.Witness("end",new StateRequest(new StateQuery.PartitionOffsets(Set.of(p)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.AFTER_WORKLOAD));steps.add(new Step.Witness("log",StateRequest.unordered(new StateQuery.LogRead(p,3,ReadIsolation.READ_UNCOMMITTED)),Step.WitnessTiming.AFTER_WORKLOAD));
        assertions.add(new ConnectionRejectionOracle("before-refusal","after-refusal",1,1));assertions.add(new CountOracle(KafkaApiKey.of(0),CountOracle.Target.REQUESTS,Comparison.EXACTLY,0,"before-outage","after-outage").onPartition(p));
        assertions.add(new StateInvariantOracle("no append while leader is unavailable",List.of(new StateInvariant.EndOffset("before-outage",p,Comparison.EXACTLY,1),new StateInvariant.EndOffset("after-outage",p,Comparison.EXACTLY,1),new StateInvariant.EndOffset("end",p,Comparison.EXACTLY,2))));assertions.add(new LogValuesOracle("log",p,List.of("before","after-recovery"),Set.of()));
        String description="An unavailable partition leader is not substituted by a reachable bootstrap broker. A fresh exact Metadata v9 read still succeeds within ten seconds; native Produce fails within its eight-second budget; backend connection refusal and absence of any selected Produce prove the outage; the same producer recovers when the leader returns.";
        reads.oracle(topic).ifPresent(assertions::add);
        answers.oracle().ifPresent(assertions::add);
        var scenario=new Scenario(DOWN,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(5));return new Catalogue.Entry(DOWN,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(PlanBuilder.generated(topic,actors,actions)));
    }
    private Catalogue.Entry throttle(){
        actors.add(Actor.idempotentProducer("seed"));actors.add(Actor.wire("probe"));actors.add(Actor.idempotentProducer("writer"));
        steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(p,new BrokerId(0))));steps.add(new Step.StartWorkload());
        actions.add(new Open("seed"));actions.add(new Produce("seed",List.of(record("seed")),45000));actions.add(new Close("seed"));actions.add(new Open("probe"));actions.add(new WireConnect("probe",0,20000));
        for(int millis:List.of(1234,Integer.MAX_VALUE))for(var api:ThrottleApi.values()){
            int key=switch(api){case PRODUCE->0;case FETCH->1;case METADATA->3;};int version=api==ThrottleApi.PRODUCE?7:12;
            String name="throttle-"+key+"-"+millis;var rule=new RuleId(name);String before=name+"-before",after=name+"-after";
            // No other actor is active on this retained route; scope partition requests, named Metadata by topic.
            var selector=new RequestSelector(KafkaApiKey.of(key),Optional.of(topic),key==3?Optional.empty():Optional.of(0),new Occurrence(1,OccurrenceScope.CLUSTER));
            at(before,false,offset(before),new Step.Inject(new FaultRule(rule,selector,RequestPhase.BEFORE_SEND,new RuleAction.PatchResponse(List.of(new ResponsePatch.SetThrottle(millis))))));
            actions.add(new WireThrottleProbe("probe",api,0,version,api==ThrottleApi.PRODUCE?"t"+millis:"",20000));answers.throttle(ActionRef.generated(actions.size()),millis);at(after,false,offset(after));
            assertions.add(new AppliedResponseOracle(rule,KafkaApiKey.of(key),p,before,after,0,OptionalInt.of(version)));
        }
        actions.add(new WireThrottleProbe("probe",ThrottleApi.METADATA,0,12,"",20000));answers.throttleObserved(ActionRef.generated(actions.size()));actions.add(new Close("probe"));
        actions.add(new Open("writer"));actions.add(new Produce("writer",List.of(record("warm")),45000));var moderate=new RuleId("native-moderate");
        at("native-before",false,offset("native-before"),new Step.Inject(new FaultRule(moderate,RequestSelector.of(KafkaApiKey.of(0),topic,0,new Occurrence(1,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_SEND,new RuleAction.PatchResponse(List.of(new ResponsePatch.SetThrottle(1500))))));
        actions.add(new NativeTimedProduce("writer",0,"throttled",20000));answers.timed(ActionRef.generated(actions.size()),0);
        // Measure immediately after the prior acknowledgement, as in the original (no remote checkpoint consumes the throttle).
        actions.add(new NativeTimedProduce("writer",0,"after-throttle",20000));answers.timed(ActionRef.generated(actions.size()),700,OptionalInt.empty(),OptionalInt.of(1500));actions.add(new NativeTimedProduce("writer",0,"after-lift",20000));answers.timed(ActionRef.generated(actions.size()),0,OptionalInt.of(1000),OptionalInt.empty());
        actions.add(new Close("writer"));steps.add(new Step.AwaitWorkload());steps.add(new Step.Witness("native-after",new StateRequest(new StateQuery.PartitionOffsets(Set.of(p)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.AFTER_WORKLOAD));steps.add(new Step.Witness("log",StateRequest.unordered(new StateQuery.LogRead(p,8,ReadIsolation.READ_UNCOMMITTED)),Step.WitnessTiming.AFTER_WORKLOAD));
        assertions.add(new AppliedResponseOracle(moderate,KafkaApiKey.of(0),p,"native-before","native-after",0,OptionalInt.empty()));assertions.add(new StateInvariantOracle("all writes retained",List.of(new StateInvariant.EndOffset("native-after",p,Comparison.EXACTLY,7))));assertions.add(new LogValuesOracle("log",p,List.of("seed","t1234","t2147483647","warm","throttled","after-throttle","after-lift"),Set.of()));
        String description="Exact Produce v7, Fetch v12 and Metadata v12 responses relay the moderate and maximum int32 throttle fields on a retained connection. A native producer observes 1500 ms and honours it on its next acknowledged record, then returns below the original one-second bound.";
        reads.oracle(topic).ifPresent(assertions::add);
        answers.oracle().ifPresent(assertions::add);
        var scenario=new Scenario(THROTTLE,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(6));return new Catalogue.Entry(THROTTLE,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(PlanBuilder.generated(topic,actors,actions)));
    }
    private Catalogue.Entry mixed(){
        var moved=new TopicPartition(topic+"-moved",0);var transientP=new TopicPartition(topic+"-transient",0);var all=Set.of(p,moved,transientP);var rule=new RuleId("transient-entity");
        actors.add(Actor.wire("retained"));actors.add(Actor.wire("retry"));
        for(var q:List.of(p,moved,transientP))steps.add(new Step.Mutate(new ClusterMutation.MoveLeader(q,new BrokerId(0))));
        steps.add(new Step.StartWorkload());actions.add(new Open("retained"));actions.add(new WireConnect("retained",0,20000));
        for(var q:List.of(p,moved,transientP)){actions.add(new WireMetadata("retained",q.topic(),9,20000,false));answers.metadata(ActionRef.generated(actions.size()),0,List.of(new ActionAnswerOracle.MetadataPartition(0,0,OptionalInt.of(0),List.of(),List.of())),List.of());}
        for(var q:List.of(p,moved,transientP)){actions.add(new WireBatchProduce("retained",7,-1,List.of(new ProduceEntity(q,"warm")),20000));answers.batch(ActionRef.generated(actions.size()),ActionAnswers.entity(q,Set.of(0)));}
        at("arm",false,offsets("before",all),new Step.Mutate(new ClusterMutation.MoveLeader(moved,new BrokerId(1))),new Step.Inject(new FaultRule(rule,RequestSelector.of(KafkaApiKey.of(0),transientP.topic(),0,new Occurrence(1,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_SEND,new RuleAction.PatchResponse(List.of(new ResponsePatch.SetPartitionError(transientP.topic(),0,KafkaErrorCode.of(19)))))));
        int ordinal=actions.size()+1;actions.add(new WireBatchProduce("retained",7,-1,List.of(new ProduceEntity(p,"mixed"),new ProduceEntity(moved,"mixed"),new ProduceEntity(transientP,"mixed")),30000));answers.batch(ActionRef.generated(actions.size()),ActionAnswers.entity(p,Set.of(0)),ActionAnswers.entity(moved,Set.of(5,6)),ActionAnswers.entity(transientP,Set.of(19)));
        at("mixed",false,offsets("mixed",all));
        actions.add(new Open("retry"));actions.add(new WireConnect("retry",0,20000,moved.topic()));int retryOrdinal=actions.size()+1;actions.add(new WireBatchProduce("retry",7,-1,List.of(new ProduceEntity(moved,"retried")),10000));answers.batch(ActionRef.generated(actions.size()),ActionAnswers.entity(moved,Set.of(0)));
        actions.add(new Close("retry"));actions.add(new Close("retained"));steps.add(new Step.AwaitWorkload());steps.add(new Step.Witness("final",new StateRequest(new StateQuery.PartitionOffsets(all),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.AFTER_WORKLOAD));
        assertions.add(new BatchProduceOracle("retained",ActionRef.generated(ordinal),"before","mixed",0,7,-1,all));assertions.add(new BatchProduceOracle("retry",ActionRef.generated(retryOrdinal),"mixed","final",1,7,-1,Set.of(moved)));
        assertions.add(new CountOracle(KafkaApiKey.of(0),CountOracle.Target.REQUESTS,Comparison.EXACTLY,1,"before","final").onPartition(p));assertions.add(new FaultResultOracle(rule,KafkaApiKey.of(0),RequestPhase.BEFORE_SEND,Optional.of(transientP),OptionalInt.of(19)));
        assertions.add(new StateInvariantOracle("per-entity independent extents",List.of(new StateInvariant.EndOffset("before",p,Comparison.EXACTLY,1),new StateInvariant.EndOffset("before",moved,Comparison.EXACTLY,1),new StateInvariant.EndOffset("before",transientP,Comparison.EXACTLY,1),new StateInvariant.EndOffset("mixed",p,Comparison.EXACTLY,2),new StateInvariant.EndOffset("mixed",moved,Comparison.EXACTLY,1),new StateInvariant.EndOffset("final",p,Comparison.EXACTLY,2),new StateInvariant.EndOffset("final",moved,Comparison.EXACTLY,2))));
        for(var q:List.of(p,moved)){String name=q.equals(p)?"healthy-log":"moved-log";steps.add(new Step.Witness(name,StateRequest.unordered(new StateQuery.LogRead(q,3,ReadIsolation.READ_UNCOMMITTED)),Step.WitnessTiming.AFTER_WORKLOAD));assertions.add(new LogValuesOracle(name,q,List.of("warm",q.equals(p)?"mixed":"retried"),Set.of()));}
        String description="One exact Produce carries three topics. Its unsplit backend response reports success, a stale leader error and a patched transient replication error; the actual client response must match every entity. Only the stale entity is retried on its newly advertised leader.";
        reads.oracle(topic).ifPresent(assertions::add);
        answers.oracle().ifPresent(assertions::add);
        var scenario=new Scenario(MIXED,new ClusterSpecification(2,List.of(new TopicSpec(topic,1),new TopicSpec(moved.topic(),1),new TopicSpec(transientP.topic(),1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(5));return new Catalogue.Entry(MIXED,"1",description,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(PlanBuilder.generated(topic,actors,actions)));
    }
    private Step.Witness offsets(String name,Set<TopicPartition> partitions){return new Step.Witness(name,new StateRequest(new StateQuery.PartitionOffsets(partitions),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private ActorWorkload.Record record(String value){return new ActorWorkload.Record(new Fixed(0),value);}
    private void at(String name,boolean live,Step... body){actions.add(new Checkpoint(name));steps.add(new Step.AwaitWorkloadCheckpoint(name,live?Step.CheckpointMode.LIVE_CONTROL_LANE:Step.CheckpointMode.QUIESCENT));steps.addAll(List.of(body));steps.add(new Step.ResumeWorkload(name));}
    private Step.Witness topology(String name){return new Step.Witness(name,new StateRequest(StateQuery.Topology.ofTopics(topic),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private Step.Witness offset(String name){return new Step.Witness(name,new StateRequest(new StateQuery.PartitionOffsets(Set.of(p)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED);}
    private Step.Witness stats(String name){return new Step.Witness(name,ConnectionRejectionEvidence.request(1),Step.WitnessTiming.WHEN_REACHED);}
}
