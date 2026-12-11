// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.scenario.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/** Given declared actions, when actual client receipts are submitted, then only bound, complete claims are admitted. */
final class NativeReceiptAdmissionCases {
    private static final int BOUND=1000;
    private static final java.util.concurrent.atomic.AtomicInteger checks=new java.util.concurrent.atomic.AtomicInteger();
    private static void pass(Runnable body){body.run();checks.incrementAndGet();}
    private static void reject(Runnable body){try{body.run();}catch(IllegalArgumentException expected){checks.incrementAndGet();return;}throw new AssertionError("invalid report admitted");}
    private static Map<studio.goodlabs.kafka.kestrel.domain.identity.ActionId,Action> actions(Action... a){var all=new java.util.LinkedHashMap<studio.goodlabs.kafka.kestrel.domain.identity.ActionId,Action>();for(int i=0;i<a.length;i++)all.put(studio.goodlabs.kafka.kestrel.domain.identity.ActionId.legacy(i+1),a[i]);return all;}
    private static void consumer(Map<studio.goodlabs.kafka.kestrel.domain.identity.ActionId,Action> a,NativeConsumerReport.Receipt... r){NativeConsumerAdmission.validate(a,Optional.of(new NativeConsumerReport(List.of(r),Map.of())));}
    private static void protocol(Map<studio.goodlabs.kafka.kestrel.domain.identity.ActionId,Action> a,ProtocolExchangeReport.Receipt... r){ProtocolExchangeAdmission.validate(a,Optional.of(new ProtocolExchangeReport(List.of(r))));}
    private static void producer(Map<studio.goodlabs.kafka.kestrel.domain.identity.ActionId,Action> a,ProducerOutcomeReport.Receipt... r){ProducerOutcomeAdmission.validate("topic",a,Optional.of(new ProducerOutcomeReport(List.of(r))),List.of());}
    static void polls(){
        var p=actions(new PollRecords("r",List.of(new OffsetValue(0,0,"a"),new OffsetValue(0,1,"b")),0,BOUND),new CommitRecord("r",0,0,BOUND),new NativeListOffset("r",0,-1,2,BOUND));
        var a=new NativeConsumerReport.Record(0,0,"a");var b=new NativeConsumerReport.Record(0,1,"b");
        var poll=new NativeConsumerReport.Poll("r",ActionId.legacy(1),List.of(a,b),List.of(),List.of());
        var commit=new NativeConsumerReport.SelectedCommit("r",ActionId.legacy(2),0,0);var offset=new NativeConsumerReport.ListOffset("r",ActionId.legacy(3),0,2);
        pass(()->consumer(p,poll,commit,offset));
        reject(()->consumer(p,poll,offset));
        reject(()->consumer(p,poll,commit,offset,offset));
        reject(()->consumer(p,new NativeConsumerReport.Poll("other",ActionId.legacy(1),List.of(a,b),List.of(),List.of()),commit,offset));
        reject(()->consumer(p,new NativeConsumerReport.Poll("r",ActionId.legacy(1),List.of(b,a),List.of(),List.of()),commit,offset));
        reject(()->consumer(p,poll,new NativeConsumerReport.SelectedCommit("r",ActionId.legacy(2),0,1),offset));
        reject(()->consumer(p,poll,commit,new NativeConsumerReport.ListOffset("r",ActionId.legacy(3),1,2)));
        var noPrior=actions(new CommitRecord("r",0,0,BOUND));
        reject(()->consumer(noPrior,new NativeConsumerReport.SelectedCommit("r",ActionId.legacy(1),0,0)));
        var prefix=actions(new PollRecords("r",List.of(new OffsetValue(0,0,"a")),0,BOUND,true));
        pass(()->consumer(prefix,poll));
        reject(()->consumer(prefix,new NativeConsumerReport.Poll("r",ActionId.legacy(1),List.of(a,new NativeConsumerReport.Record(1,0,"b")),List.of(),List.of())));
        reject(()->consumer(prefix,new NativeConsumerReport.Poll("r",ActionId.legacy(1),List.of(a,a),List.of(),List.of())));
        var positions=actions(new PollRecords("r",List.of(new OffsetValue(0,0,""),new OffsetValue(0,1,"")),0,BOUND,false,false,PollErrors.STRICT,true));
        pass(()->consumer(positions,poll));
        var unordered=actions(new PollRecords("r",List.of(new OffsetValue(0,0,"b"),new OffsetValue(0,1,"a")),0,BOUND,false,true));
        pass(()->consumer(unordered,poll));
        reject(()->consumer(unordered,new NativeConsumerReport.Poll("r",ActionId.legacy(1),List.of(a,new NativeConsumerReport.Record(0,1,"c")),List.of(),List.of())));
        var error=actions(new PollRecords("r",List.of(),6,BOUND));
        pass(()->consumer(error,new NativeConsumerReport.Poll("r",ActionId.legacy(1),List.of(),List.of("not leader"),List.of(6))));
        reject(()->consumer(error,new NativeConsumerReport.Poll("r",ActionId.legacy(1),List.of(),List.of("not leader"),List.of(7))));
        reject(()->consumer(error,new NativeConsumerReport.Poll("r",ActionId.legacy(1),List.of(a),List.of("not leader"),List.of(6))));
        var tolerant=actions(new PollRecords("r",List.of(new OffsetValue(0,0,"a")),0,BOUND,false,false,PollErrors.DATA_LOSS_ONLY));
        pass(()->consumer(tolerant,new NativeConsumerReport.Poll("r",ActionId.legacy(1),List.of(a),List.of("data loss"),List.of(-2))));
        reject(()->consumer(tolerant,new NativeConsumerReport.Poll("r",ActionId.legacy(1),List.of(a),List.of("data loss"),List.of(-1))));
        var nativePlan=actions(new PollNative("r",PollMode.CONTAINS_VALUE,"a",false,BOUND));
        pass(()->consumer(nativePlan,poll));
        reject(()->consumer(nativePlan,new NativeConsumerReport.Poll("r",ActionId.legacy(1),List.of(b),List.of(),List.of())));
        var topicPlan=actions(new PollTopicRecords("r",List.of(new TopicOffsetValue("x",0,0,"a"),new TopicOffsetValue("y",0,0,"b")),false,BOUND));
        var x=new NativeConsumerReport.TopicRecord("x",0,0,"a");var y=new NativeConsumerReport.TopicRecord("y",0,0,"b");
        pass(()->consumer(topicPlan,new NativeConsumerReport.TopicPoll("r",ActionId.legacy(1),List.of(y,x),List.of())));
        reject(()->consumer(topicPlan,new NativeConsumerReport.TopicPoll("r",ActionId.legacy(1),List.of(x,x),List.of())));
    }
    static void consumerLifecycle(){
        var p=actions(new StartPollWindow("r",100),new JoinPollWindow("r"),new AwaitDirectFetch("r",BOUND),new ResetAbandonablePoll("r",BOUND),new AwaitDiscovery("r",true,BOUND),new CommitConsumed("r",BOUND));
        var w=new NativeConsumerReport.Window("r",ActionId.legacy(2),ActionId.legacy(1),100,2);var f=new NativeConsumerReport.FetchStart("r",ActionId.legacy(3),true,1);var r=new NativeConsumerReport.Reset("r",ActionId.legacy(4),2,true,true);var d=new NativeConsumerReport.Discovery("r",ActionId.legacy(5),1,Optional.of(true));var c=new NativeConsumerReport.Commit("r",ActionId.legacy(6));
        pass(()->consumer(p,w,f,r,d,c));
        reject(()->consumer(p,new NativeConsumerReport.Window("r",ActionId.legacy(2),ActionId.legacy(1),99,2),f,r,d,c));
        reject(()->consumer(p,new NativeConsumerReport.Window("r",ActionId.legacy(2),ActionId.legacy(1),100,0),f,r,d,c));
        reject(()->consumer(p,w,new NativeConsumerReport.FetchStart("r",ActionId.legacy(3),false,1),r,d,c));
        reject(()->consumer(p,w,f,new NativeConsumerReport.Reset("r",ActionId.legacy(4),2,true,false),d,c));
        reject(()->consumer(p,w,f,r,new NativeConsumerReport.Discovery("r",ActionId.legacy(5),1,Optional.empty()),c));
        reject(()->consumer(p,w,f,r,d));
        var e=actions(new CheckConsumerErrors("r",OptionalInt.empty(),false,BOUND),new CheckConsumerErrors("r",OptionalInt.of(29),true,BOUND));
        var auth=new NativeConsumerReport.Error("auth",OptionalInt.of(29),Optional.of(false));var initial=new NativeConsumerReport.Errors("r",ActionId.legacy(1),List.of());var finalErrors=new NativeConsumerReport.Errors("r",ActionId.legacy(2),List.of(auth));
        pass(()->NativeConsumerAdmission.validate(e,Optional.of(new NativeConsumerReport(List.of(initial,finalErrors),Map.of("r",List.of("auth"))))));
        reject(()->NativeConsumerAdmission.validate(e,Optional.of(new NativeConsumerReport(List.of(initial,finalErrors),Map.of("r",List.of("other"))))));
        reject(()->NativeConsumerAdmission.validate(e,Optional.of(new NativeConsumerReport(List.of(finalErrors,initial),Map.of("r",List.of("auth"))))));
        reject(()->NativeConsumerAdmission.validate(e,Optional.of(new NativeConsumerReport(List.of(initial,new NativeConsumerReport.Errors("r",ActionId.legacy(2),List.of(new NativeConsumerReport.Error("auth",OptionalInt.of(29),Optional.of(true))))),Map.of("r",List.of("auth"))))));
    }
    static void protocolExchanges(){
        var meta=new WireMetadata("wire","topic",12,0,List.of(new MetadataPartition(0,0,OptionalInt.of(1),List.of(1),List.of())),List.of(2),BOUND,false,true);
        var part=new ProtocolExchangeReport.Partition(0,0,1,List.of(1),List.of());
        var m=new ProtocolExchangeReport.Metadata("wire",ActionId.legacy(1),"topic",0,List.of(part),List.of(1),"1".repeat(32),OptionalInt.of(2));
        var admin=new TopicAdmin("wire",TopicAdminKind.DESCRIBE_CONFIG,List.of(new TopicAdminResource("topic",0,"cleanup.policy","compact",0)),BOUND,false,AdminRoute.CONTROLLER,OptionalInt.of(4));
        var verdict=new ProtocolExchangeReport.Verdict("topic",0,Optional.of("compact"));
        var a=new ProtocolExchangeReport.Admin("wire",ActionId.legacy(2),List.of(verdict),ProtocolExchangeReport.Route.CONTROLLER,OptionalInt.of(4));
        var p=actions(meta,admin);
        pass(()->protocol(p,m,a));
        reject(()->protocol(p,m,new ProtocolExchangeReport.Admin("wire",ActionId.legacy(2),List.of(verdict),ProtocolExchangeReport.Route.DIRECT_CONTROLLER,OptionalInt.of(4))));
        reject(()->protocol(p,m,new ProtocolExchangeReport.Admin("wire",ActionId.legacy(2),List.of(new ProtocolExchangeReport.Verdict("topic",0,Optional.empty())),ProtocolExchangeReport.Route.CONTROLLER,OptionalInt.of(4))));
        reject(()->protocol(p,new ProtocolExchangeReport.Metadata("wire",ActionId.legacy(1),"topic",0,List.of(part),List.of(1,2),"1".repeat(32),OptionalInt.of(2)),a));
        reject(()->protocol(p,new ProtocolExchangeReport.Metadata("wire",ActionId.legacy(1),"topic",0,List.of(part),List.of(1),"1".repeat(32),OptionalInt.empty()),a));
        reject(()->protocol(p,new ProtocolExchangeReport.Metadata("wire",ActionId.legacy(1),"topic",0,List.of(part),List.of(1),"0".repeat(32),OptionalInt.of(2)),a));
        var topology=new ProtocolExchangeReport(List.of(m,a)).topology().orElseThrow();
        if(topology.receipts().size()!=1 || !topology.receipts().get(0).topicId().equals(m.topicId()))throw new AssertionError("lost topology projection");
        var pipeline=actions(new MetadataPipeline("wire",PipelineMode.SEND,List.of("a","b"),BOUND),new MetadataPipeline("wire",PipelineMode.QUIET,List.of("a","b"),BOUND),new MetadataPipeline("wire",PipelineMode.DRAIN,List.of("a","b"),BOUND));
        var sent=new ProtocolExchangeReport.Pipeline("wire",ActionId.legacy(1),List.of(1,2),List.of(),Optional.empty());var quiet=new ProtocolExchangeReport.Pipeline("wire",ActionId.legacy(2),List.of(),List.of(),Optional.of(true));
        var drain=new ProtocolExchangeReport.Pipeline("wire",ActionId.legacy(3),List.of(),List.of(new ProtocolExchangeReport.Response(1,"a"),new ProtocolExchangeReport.Response(2,"b")),Optional.empty());
        pass(()->protocol(pipeline,sent,quiet,drain));
        reject(()->protocol(pipeline,sent,quiet,new ProtocolExchangeReport.Pipeline("wire",ActionId.legacy(3),List.of(),List.of(new ProtocolExchangeReport.Response(2,"b"),new ProtocolExchangeReport.Response(1,"a")),Optional.empty())));
        reject(()->protocol(pipeline,sent,new ProtocolExchangeReport.Pipeline("wire",ActionId.legacy(2),List.of(),List.of(),Optional.of(false)),drain));
        var timing=actions(new WireThrottleProbe("wire",ThrottleApi.PRODUCE,0,7,"v",OptionalInt.of(10),BOUND),new NativeTimedProduce("p",0,"v",10,OptionalInt.of(100),OptionalInt.of(10),BOUND),new WireInitProducerId("wire",4,BOUND));
        var t=new ProtocolExchangeReport.Throttle("wire",ActionId.legacy(1),10);var timed=new ProtocolExchangeReport.TimedProduce("p",ActionId.legacy(2),20_000_000,0,List.of(10));var init=new ProtocolExchangeReport.InitIdentity("wire",ActionId.legacy(3),123,1,4);
        pass(()->protocol(timing,t,timed,init));
        reject(()->protocol(timing,new ProtocolExchangeReport.Throttle("wire",ActionId.legacy(1),9),timed,init));
        reject(()->protocol(timing,t,new ProtocolExchangeReport.TimedProduce("p",ActionId.legacy(2),100_000_000,0,List.of(10)),init));
        reject(()->protocol(timing,t,new ProtocolExchangeReport.TimedProduce("p",ActionId.legacy(2),20_000_000,0,List.of(9)),init));
        reject(()->protocol(timing,t,timed,new ProtocolExchangeReport.InitIdentity("wire",ActionId.legacy(3),123,1,3)));
    }
    static void producerOutcomes(){
        var p=actions(new ProduceAttempt("p",new ActorWorkload.Record(new Fixed(0),"v"),AttemptOutcome.ERROR_CODES,Set.of(6),BOUND,0),new ActorWorkload.FailedCommit("p",BOUND,OptionalInt.of(47)),new StageTransactionalOffset("p","g",3,BOUND),new StableOffsetFetch("g",0,OptionalLong.of(3),BOUND,true));
        var a=new ProducerOutcomeReport.Attempt("p",ActionId.legacy(1),"topic",0,false,"not leader",OptionalInt.of(6),false);var c=new ProducerOutcomeReport.FailedCommit("p",ActionId.legacy(2),"fenced",OptionalInt.of(47),true);var s=new ProducerOutcomeReport.StagedOffset("p",ActionId.legacy(3),"g",12,2,0,0);var f=new ProducerOutcomeReport.StableOffset("g",ActionId.legacy(4),0,0,OptionalLong.of(3),2);
        pass(()->producer(p,a,c,s,f));
        reject(()->producer(p,c,s,f));
        reject(()->producer(p,new ProducerOutcomeReport.Attempt("p",ActionId.legacy(1),"wrong",0,false,"not leader",OptionalInt.of(6),false),c,s,f));
        reject(()->producer(p,new ProducerOutcomeReport.Attempt("p",ActionId.legacy(1),"topic",0,false,"other",OptionalInt.of(7),false),c,s,f));
        reject(()->producer(p,new ProducerOutcomeReport.Attempt("p",ActionId.legacy(1),"topic",0,false,"not leader",OptionalInt.of(6),true),c,s,f));
        reject(()->producer(p,a,new ProducerOutcomeReport.FailedCommit("p",ActionId.legacy(2),"fenced",OptionalInt.of(47),false),s,f));
        reject(()->producer(p,a,c,new ProducerOutcomeReport.StagedOffset("p",ActionId.legacy(3),"wrong",12,2,0,0),f));
        reject(()->producer(p,a,c,s,new ProducerOutcomeReport.StableOffset("g",ActionId.legacy(4),0,0,OptionalLong.empty(),2)));
        var identity=actions(new ObserveProducerIdentity("p",BOUND));var id=new NativeProducerIdentityReport.Observation("p",ActionId.legacy(1),12,2);
        pass(()->ProducerOutcomeAdmission.validate("topic",identity,Optional.empty(),List.of(id)));
        reject(()->ProducerOutcomeAdmission.validate("topic",identity,Optional.empty(),List.of()));
        reject(()->ProducerOutcomeAdmission.validate("topic",identity,Optional.empty(),List.of(new NativeProducerIdentityReport.Observation("other",ActionId.legacy(1),12,2))));
    }
    public static void main(String[] args){polls();consumerLifecycle();protocolExchanges();producerOutcomes();System.out.println("PASS "+checks+" native consumer/protocol/producer receipt checks");}
}
