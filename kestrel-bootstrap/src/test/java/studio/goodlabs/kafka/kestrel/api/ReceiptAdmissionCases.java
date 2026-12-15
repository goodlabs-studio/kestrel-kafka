// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.scenario.*;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/** Executable semantic-contract examples. Every negative starts from an admitted report. */
final class ReceiptAdmissionCases {
    private static final int BOUND=1000;
    private static final java.util.concurrent.atomic.AtomicInteger checks = new java.util.concurrent.atomic.AtomicInteger();
    private static void pass(Runnable body) {body.run();checks.incrementAndGet();}
    private static void reject(Runnable body) {try{body.run();}catch(IllegalArgumentException expected){checks.incrementAndGet();return;}throw new AssertionError("invalid report admitted");}
    private static Map<studio.goodlabs.kafka.kestrel.domain.identity.ActionId,Action> actions(Action... values){var all=new java.util.LinkedHashMap<studio.goodlabs.kafka.kestrel.domain.identity.ActionId,Action>();for(int i=0;i<values.length;i++)all.put(studio.goodlabs.kafka.kestrel.domain.identity.ActionId.generated(i+1),values[i]);return all;}
    static void batchAndDeparture(){
        var a=new GroupOffsetResult("g",0,OptionalLong.of(10));var b=new GroupOffsetResult("h",14,OptionalLong.empty());
        var plan=actions(new BatchOffsetFetch("wire",0,List.of(a.group(),b.group()),BOUND));
        var r=new BatchOffsetFetchReport.Receipt("wire",ActionId.generated(1),List.of(a,b));
        pass(()->ActorReceiptFamilies.batchOffsets(plan,List.of(r)));
        reject(()->ActorReceiptFamilies.batchOffsets(plan,List.of()));
        reject(()->ActorReceiptFamilies.batchOffsets(plan,List.of(r,r)));
        reject(()->ActorReceiptFamilies.batchOffsets(plan,List.of(new BatchOffsetFetchReport.Receipt("wire",ActionId.generated(1),List.of(b,a)))));
        reject(()->ActorReceiptFamilies.batchOffsets(plan,List.of(new BatchOffsetFetchReport.Receipt("foreign",ActionId.generated(1),List.of(a,b)))));
        var departure=actions(new OffsetRequest("old","g",OffsetMode.START_COMMIT,OptionalLong.of(7),Optional.empty(),BOUND),new OffsetRequest("old","g",OffsetMode.DEPART,OptionalLong.empty(),Optional.of(ActionRef.generated(1)),BOUND),new OffsetRequest("fresh","h",OffsetMode.FETCH,OptionalLong.empty(),Optional.empty(),BOUND),new OffsetRequest("fresh","h",OffsetMode.COMMIT,OptionalLong.of(9),Optional.empty(),BOUND));
        var closed=new OffsetDepartureReport.Receipt("old",ActionId.generated(2),"g",OptionalInt.empty(),OptionalLong.empty(),Optional.of(ActionId.generated(1)));
        var absent=new OffsetDepartureReport.Receipt("fresh",ActionId.generated(3),"h",OptionalInt.of(69),OptionalLong.of(-1),Optional.empty());
        var refused=new OffsetDepartureReport.Receipt("fresh",ActionId.generated(4),"h",OptionalInt.of(22),OptionalLong.empty(),Optional.empty());
        pass(()->ActorReceiptFamilies.offsetDeparture(departure,List.of(closed,absent,refused)));
        reject(()->ActorReceiptFamilies.offsetDeparture(departure,List.of(absent,refused)));
    }
    static void overlapping(){
        var plan=actions(new StartTransactionInit("old",BOUND),new AwaitTransactionInit("old",ActionRef.generated(1)),new ProbeSupersededTransaction("old","newer","x",BOUND));
        var init=new OverlappingInitReport.Init("old",ActionId.generated(2),ActionId.generated(1),0,OptionalLong.of(9),OptionalInt.of(1));
        var refusal=new OverlappingInitReport.Init("old",ActionId.generated(2),ActionId.generated(1),47,OptionalLong.empty(),OptionalInt.empty());
        var probe=new OverlappingInitReport.Probe("old",ActionId.generated(3),List.of(47,47,47));var skipped=new OverlappingInitReport.Probe("old",ActionId.generated(3),List.of());
        pass(()->ActorReceiptFamilies.overlappingInit(plan,List.of(init),List.of(probe)));
        pass(()->ActorReceiptFamilies.overlappingInit(plan,List.of(refusal),List.of(skipped)));
        reject(()->ActorReceiptFamilies.overlappingInit(plan,List.of(init),List.of(skipped)));
        reject(()->ActorReceiptFamilies.overlappingInit(plan,List.of(refusal),List.of(probe)));
        reject(()->ActorReceiptFamilies.overlappingInit(plan,List.of(init),List.of()));
        reject(()->ActorReceiptFamilies.overlappingInit(plan,List.of(init),List.of(new OverlappingInitReport.Probe("foreign",ActionId.generated(3),List.of(47,47,47)))));
    }
    static void keyed(){
        var plan=actions(new ProduceKeyed("writer",List.of(new KeyedRecord("a","a"),new KeyedRecord("b","b"),new KeyedRecord("c","c")),1,4,List.of(2,3),BOUND),new PollProduced("reader","writer",ActionRef.generated(1),BOUND));
        var a=new KeyedBatchReport.Record(2,0,"a","a");var b=new KeyedBatchReport.Record(3,0,"b","b");var c=new KeyedBatchReport.Record(3,1,"c","c");
        var p=new KeyedBatchReport.Receipt("writer",ActionId.generated(1),"t",List.of(a,b));var r=new KeyedBatchReport.Receipt("reader",ActionId.generated(2),"t",List.of(b,a));
        pass(()->ActorReceiptFamilies.keyed("t",plan,List.of(p,r)));
        reject(()->ActorReceiptFamilies.keyed("t",plan,List.of(p)));
        reject(()->ActorReceiptFamilies.keyed("t",plan,List.of(new KeyedBatchReport.Receipt("writer",ActionId.generated(1),"t",List.of(a)),r)));
        reject(()->ActorReceiptFamilies.keyed("t",plan,List.of(new KeyedBatchReport.Receipt("writer",ActionId.generated(1),"t",List.of(a,b,c)),new KeyedBatchReport.Receipt("reader",ActionId.generated(2),"t",List.of(a,b,c)))));
        reject(()->ActorReceiptFamilies.keyed("t",plan,List.of(p,new KeyedBatchReport.Receipt("reader",ActionId.generated(2),"t",List.of(a,new KeyedBatchReport.Record(3,0,"wrong","b"))))));
        // a batch that names a topic of the cluster: the receipts of the producer and of its reader name that topic, and no other
        var named=actions(new ProduceKeyed("writer",List.of(new KeyedRecord("a","a"),new KeyedRecord("b","b")),2,4,List.of(),BOUND,studio.goodlabs.kafka.kestrel.domain.identity.TopicRef.named("audit")),new PollProduced("reader","writer",ActionRef.generated(1),BOUND));
        var np=new KeyedBatchReport.Receipt("writer",ActionId.generated(1),"audit",List.of(a,b));var nr=new KeyedBatchReport.Receipt("reader",ActionId.generated(2),"audit",List.of(b,a));
        pass(()->ActorReceiptFamilies.keyed("t",named,List.of(np,nr)));
        reject(()->ActorReceiptFamilies.keyed("t",named,List.of(new KeyedBatchReport.Receipt("writer",ActionId.generated(1),"t",List.of(a,b)),new KeyedBatchReport.Receipt("reader",ActionId.generated(2),"t",List.of(b,a)))));
        reject(()->ActorReceiptFamilies.keyed("t",named,List.of(new KeyedBatchReport.Receipt("writer",ActionId.generated(1),"other",List.of(a,b)),new KeyedBatchReport.Receipt("reader",ActionId.generated(2),"other",List.of(b,a)))));
        reject(()->ActorReceiptFamilies.keyed("t",named,List.of(np,new KeyedBatchReport.Receipt("reader",ActionId.generated(2),"t",List.of(b,a)))));
        // a batch that names no topic is answered by a receipt that names the primary topic, not the second
        reject(()->ActorReceiptFamilies.keyed("t",plan,List.of(new KeyedBatchReport.Receipt("writer",ActionId.generated(1),"audit",List.of(a,b)),new KeyedBatchReport.Receipt("reader",ActionId.generated(2),"audit",List.of(b,a)))));
    }
    static void coordinator(){
        var plan=actions(new LookupCoordinator("probe",CoordinatorKind.GROUP,4,List.of("g"),false,BOUND),new BindGroupCoordinator("member","probe",ActionRef.generated(1),BOUND),new LookupCoordinator("probe",CoordinatorKind.TRANSACTION,3,List.of("txn"),false,BOUND),new InitAtCoordinator("probe",ActionRef.generated(3),"txn",CoordinatorRoute.OTHER,BOUND));
        var g=new CoordinatorDiscoveryReport.Lookup("probe",ActionId.generated(1),CoordinatorKind.GROUP,4,1,List.of(),List.of(new CoordinatorDiscoveryReport.Key("g",0,0,"zero:9092")));
        var t=new CoordinatorDiscoveryReport.Lookup("probe",ActionId.generated(3),CoordinatorKind.TRANSACTION,3,1,List.of(),List.of(new CoordinatorDiscoveryReport.Key("txn",0,0,"zero:9092")));
        var init=new CoordinatorDiscoveryReport.Init("probe",ActionId.generated(4),ActionId.generated(3),"txn",1,16,"one:9092");
        var binding=new CoordinatorDiscoveryReport.GroupBinding("member",ActionId.generated(2),"probe",ActionId.generated(1),"g",0,"zero:9092");
        pass(()->ActorReceiptFamilies.coordinator(plan,List.of(g,t),List.of(init)));
        pass(()->ActorReceiptFamilies.groupBindings(plan,Map.of("member","g"),List.of(g,t),List.of(binding)));
        reject(()->ActorReceiptFamilies.coordinator(plan,List.of(g,t),List.of(new CoordinatorDiscoveryReport.Init("probe",ActionId.generated(4),ActionId.generated(3),"txn",0,16,"zero:9092"))));
        reject(()->ActorReceiptFamilies.coordinator(plan,List.of(g,new CoordinatorDiscoveryReport.Lookup("probe",ActionId.generated(3),CoordinatorKind.TRANSACTION,3,2,List.of(15),t.keys())),List.of(init)));
        reject(()->ActorReceiptFamilies.groupBindings(plan,Map.of("member","other"),List.of(g,t),List.of(binding)));
        reject(()->ActorReceiptFamilies.groupBindings(plan,Map.of("member","g"),List.of(g,t),List.of(new CoordinatorDiscoveryReport.GroupBinding("member",ActionId.generated(2),"probe",ActionId.generated(1),"g",0,"other:9092"))));
    }
    static void external(){
        var plan=new PlanBuilder().operations(List.of(new ExternalOpen("writer","native-profile",ExternalRole.PRODUCER,0,BOUND),new ExternalSend("writer",List.of("r0"),BOUND,true),new ExternalFinish("writer",BOUND),new Open("wire"),new ProbeApiVersions("wire",List.of(0),BOUND),new Close("wire"))).build("topic",List.of(Actor.external("writer"),Actor.wire("wire")));
        var open=new ExternalNativeReport.Receipt("writer",ActionId.generated(1),"native-profile",true,List.of(),List.of());
        var sent=new ExternalNativeReport.Receipt("writer",ActionId.generated(2),"native-profile",true,List.of("r0"),List.of("r0"));
        var finished=new ExternalNativeReport.Receipt("writer",ActionId.generated(3),"native-profile",true,List.of(),List.of());
        var versions=new ApiVersionReport(List.of(new ApiVersionReport.Probe("wire",ActionId.generated(5),List.of(new ApiVersionReport.Range(0,0,12)))));
        var ordinals=java.util.stream.IntStream.rangeClosed(1,6).mapToObj(ActionId::generated).toList();var actors=List.of("writer","wire");
        var valid=new ActorReportContract.Completion(ordinals,actors,List.of(new ExternalNativeReport(List.of(open,sent,finished)),versions));
        pass(()->ActorReportContract.validateJava(plan,valid));
        reject(()->ActorReportContract.validateJava(plan,new ActorReportContract.Completion(ordinals,actors,List.of(versions))));
        reject(()->ActorReportContract.validateJava(plan,new ActorReportContract.Completion(ordinals,actors,List.of(new ExternalNativeReport(List.of(open,new ExternalNativeReport.Receipt("writer",ActionId.generated(2),"native-profile",true,List.of("r0"),List.of()),finished)),versions))));
        reject(()->ActorReportContract.validateJava(plan,new ActorReportContract.Completion(ordinals,actors,List.of(new ExternalNativeReport(List.of(open,sent,finished)),new ApiVersionReport(List.of(new ApiVersionReport.Probe("wire",ActionId.generated(5),List.of(new ApiVersionReport.Range(1,0,12)))))))));
        reject(()->ActorReportContract.validateJava(plan,new ActorReportContract.Completion(ordinals,actors,List.of(new ExternalNativeReport(List.of(open,sent,finished)),versions,new BatchOffsetFetchReport(List.of(new BatchOffsetFetchReport.Receipt("wire",ActionId.generated(5),List.of(new GroupOffsetResult("g",0,OptionalLong.of(0))))))))));
    }
    static void epoch(){
        var plan=actions(new CaptureLeaderEpoch("wire",0,Optional.empty(),0,BOUND),new CaptureLeaderEpoch("wire",0,Optional.of(ActionRef.generated(1)),1,BOUND),new EpochEndOffset("wire",0,ActionRef.generated(2),ActionRef.generated(1),BOUND));
        var a=new LeaderEpochReport.Capture("wire",ActionId.generated(1),"t",0,0,5,"1".repeat(32));var b=new LeaderEpochReport.Capture("wire",ActionId.generated(2),"t",0,1,6,"1".repeat(32));
        var result=new LeaderEpochReport.Result(0,5,3);var query=new LeaderEpochReport.Query("wire",ActionId.generated(3),6,5,result,result);
        pass(()->ActorReceiptFamilies.leaderEpoch("t",plan,List.of(a,b),List.of(query)));
        reject(()->ActorReceiptFamilies.leaderEpoch("t",plan,List.of(a,b),List.of()));
        reject(()->ActorReceiptFamilies.leaderEpoch("t",plan,List.of(b,a),List.of(query)));
        reject(()->ActorReceiptFamilies.leaderEpoch("t",plan,List.of(a,new LeaderEpochReport.Capture("wire",ActionId.generated(2),"t",0,1,7,"1".repeat(32))),List.of(query)));
    }
    /** A capture that names a topic is reported with that topic, and an epoch lookup is of the topic its two captures name (#525, S24f). */
    static void namedTopicEpochs(){
        var audit=studio.goodlabs.kafka.kestrel.domain.identity.TopicRef.named("audit");
        var plan=actions(new CaptureLeaderEpoch("wire",0,Optional.empty(),0,BOUND,audit),new CaptureLeaderEpoch("wire",0,Optional.empty(),0,BOUND),new EpochEndOffset("wire",0,ActionRef.generated(1),ActionRef.generated(1),BOUND));
        var named=new LeaderEpochReport.Capture("wire",ActionId.generated(1),"audit",0,0,5,"1".repeat(32));var primary=new LeaderEpochReport.Capture("wire",ActionId.generated(2),"t",0,0,5,"2".repeat(32));
        var result=new LeaderEpochReport.Result(0,5,3);var query=new LeaderEpochReport.Query("wire",ActionId.generated(3),5,5,result,result);
        pass(()->ActorReceiptFamilies.leaderEpoch("t",plan,List.of(named,primary),List.of(query)));
        // the primary topic's capture for a request that named the second, an unrelated topic and the second's capture for a request that named none
        reject(()->ActorReceiptFamilies.leaderEpoch("t",plan,List.of(new LeaderEpochReport.Capture("wire",ActionId.generated(1),"t",0,0,5,"1".repeat(32)),primary),List.of(query)));
        reject(()->ActorReceiptFamilies.leaderEpoch("t",plan,List.of(new LeaderEpochReport.Capture("wire",ActionId.generated(1),"other",0,0,5,"1".repeat(32)),primary),List.of(query)));
        reject(()->ActorReceiptFamilies.leaderEpoch("t",plan,List.of(named,new LeaderEpochReport.Capture("wire",ActionId.generated(2),"audit",0,0,5,"2".repeat(32))),List.of(query)));
        // a lookup whose two captures name different topics has no topic of its own
        var mixed=actions(new CaptureLeaderEpoch("wire",0,Optional.empty(),0,BOUND,audit),new CaptureLeaderEpoch("wire",0,Optional.empty(),0,BOUND),new EpochEndOffset("wire",0,ActionRef.generated(1),ActionRef.generated(2),BOUND));
        reject(()->ActorReceiptFamilies.leaderEpoch("t",mixed,List.of(named,new LeaderEpochReport.Capture("wire",ActionId.generated(2),"t",0,0,5,"1".repeat(32))),List.of(query)));
    }
    static void outstanding(){
        var plan=actions(new MemberRequest("member",MemberOperation.HEARTBEAT,"member","member",false,BOUND),new StartRawProduce("writer",0,"v",100,BOUND),new AwaitRawProduce("writer",ActionRef.generated(2),BOUND));
        var member=new OutstandingRequestReport.Member("member",ActionId.generated(1),"id",OptionalInt.of(2),25,"",OptionalInt.empty());
        var raw=new OutstandingRequestReport.Raw("writer",ActionId.generated(2),OptionalInt.of(7),false,0,0,0,100);
        var closed=new OutstandingRequestReport.Raw("writer",ActionId.generated(2),OptionalInt.empty(),true,0,1,1,100);
        pass(()->ActorReceiptFamilies.outstanding(plan,List.of(member),List.of(raw)));
        pass(()->ActorReceiptFamilies.outstanding(plan,List.of(member),List.of(closed)));
        reject(()->ActorReceiptFamilies.outstanding(plan,List.of(member),List.of()));
        // a response other than the one the experiment expects is an honest observation: admitted, judged by the RawDisconnectOracle
        pass(()->ActorReceiptFamilies.outstanding(plan,List.of(member),List.of(new OutstandingRequestReport.Raw("writer",ActionId.generated(2),OptionalInt.of(6),false,0,0,0,100))));
        reject(()->ActorReceiptFamilies.outstanding(plan,List.of(member),List.of(new OutstandingRequestReport.Raw("writer",ActionId.generated(2),OptionalInt.of(7),false,0,0,0,BOUND))));
        reject(()->ActorReceiptFamilies.outstanding(plan,List.of(new OutstandingRequestReport.Member("member",ActionId.generated(1),"id",OptionalInt.empty(),25,"",OptionalInt.empty())),List.of(raw)));
    }
    static void transaction(){
        var plan=actions(new ResolveTransaction("writer",Optional.empty(),0,0,BOUND,false,BOUND),new SettleTransaction("writer",ActionRef.generated(1)),new RecoverTransaction("next","writer",ActionRef.generated(1),Optional.of(new ActorWorkload.Record(new Fixed(0),"v")),"",BOUND),new ReadValuesWindow(0,ReadIsolation.READ_COMMITTED,BOUND,"read"));
        var committed=new TransactionResolutionReport.Resolution("writer",ActionId.generated(1),false,"",true,true,"",false,"");
        var failed=new TransactionResolutionReport.Resolution("writer",ActionId.generated(1),false,"",true,false,"error",true,"");
        var skipped=new TransactionResolutionReport.Recovery("next",ActionId.generated(3),ActionId.generated(1),true,false,Optional.empty());var recovered=new TransactionResolutionReport.Recovery("next",ActionId.generated(3),ActionId.generated(1),false,true,Optional.empty());
        pass(()->ActorReceiptFamilies.transactionResolution(plan,List.of(committed),List.of(skipped)));
        pass(()->ActorReceiptFamilies.transactionResolution(plan,List.of(failed),List.of(recovered)));
        reject(()->ActorReceiptFamilies.transactionResolution(plan,List.of(committed),List.of(recovered)));
        reject(()->ActorReceiptFamilies.transactionResolution(plan,List.of(failed),List.of(skipped)));
        reject(()->ActorReceiptFamilies.transactionResolution(plan,List.of(committed),List.of()));
        // a recovery that reprocesses an input reports the record it consumed: that it is the request's input is the definition's judgment (ActionAnswerOracle.ProcessedInput), so a
        // validly attributed receipt for another record is an honest observation, admitted and then Failed; a receipt that reports none is an omitted observation and refused
        var reprocess=actions(new ResolveTransaction("writer",Optional.empty(),0,0,BOUND,false,BOUND),new SettleTransaction("writer",ActionRef.generated(1)),new RecoverTransaction("next","writer",ActionRef.generated(1),Optional.empty(),"out",BOUND));
        pass(()->ActorReceiptFamilies.transactionResolution(reprocess,List.of(failed),List.of(new TransactionResolutionReport.Recovery("next",ActionId.generated(3),ActionId.generated(1),false,true,Optional.of("in")))));
        pass(()->ActorReceiptFamilies.transactionResolution(reprocess,List.of(failed),List.of(new TransactionResolutionReport.Recovery("next",ActionId.generated(3),ActionId.generated(1),false,true,Optional.of("other")))));
        reject(()->ActorReceiptFamilies.transactionResolution(reprocess,List.of(failed),List.of(new TransactionResolutionReport.Recovery("next",ActionId.generated(3),ActionId.generated(1),false,true,Optional.empty()))));
        // a failed abort is an honest observation: admitted, judged by ActionAnswerOracle.ResolutionAbort
        pass(()->ActorReceiptFamilies.transactionResolution(plan,List.of(new TransactionResolutionReport.Resolution("writer",ActionId.generated(1),false,"",true,false,"error",true,"abort failed")),List.of(recovered)));
    }
    static void catalogue(){
        var supported=Catalogue.list().stream().filter(e->e.actorWorkload().map(ActorReportContract::supportsJava).orElse(false)).toList();
        if(supported.size()!=Catalogue.list().stream().filter(e->e.actorWorkload().isPresent()).count())throw new AssertionError("Java catalogue admission changed: "+supported.size());
        for(var e:supported){
            if(e.scenario().assertions().stream().anyMatch(a->a instanceof NoLossOracle || a instanceof NoUnjustifiedDuplicatesOracle || a instanceof FaultEffectivenessOracle))throw new AssertionError("admitted catalogue has an unsupported report oracle: "+e.id());
        }
        // A completed ordinal cannot replace any newly admitted report. Exercise the actual plans, not just isolated helpers.
        for(var id:List.of("coordinator.ordered-directory-batches","consumer.departed-offset-commit","transaction.overlapping-init-fencing","metadata.leader-epoch-history","consumer.mixed-offset-fetch","client.sarama-broker-roll","consumer.late-join-after-removal","transaction.unknown-producer-recovery")) {
            var p=Catalogue.instantiate(id,Catalogue.list().stream().filter(e->e.id().equals(id)).findFirst().orElseThrow().revision(),Map.of()).actorWorkload().orElseThrow();
            if(!ActorReportContract.supportsJava(p))throw new AssertionError("expected plan supported: "+id);
            var done=p.ids();
            reject(()->ActorReportContract.validateJava(p,new ActorReportContract.Completion(done,p.actors().stream().map(Actor::id).toList(),List.of())));
        }
        System.out.println("PASS 162 admitted default plans; catalogue missing receipt checks");
    }
    public static void main(String[] args){batchAndDeparture();overlapping();keyed();coordinator();external();epoch();outstanding();transaction();catalogue();System.out.println("PASS "+checks+" positive/negative receipt-admission cases");}
}
