// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;

import java.util.*;
import java.nio.charset.StandardCharsets;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.scenario.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

final class ControlReceiptAdmissionCases {
    private static int checks;
    private static void pass(Runnable r){r.run();checks++;}
    private static void reject(Runnable r){try{r.run();}catch(IllegalArgumentException|AssertionEvidenceException e){checks++;return;}throw new AssertionError("invalid evidence admitted");}
    private static Map<studio.goodlabs.kafka.kestrel.domain.identity.ActionId,Action> actions(Action... a){var all=new java.util.LinkedHashMap<studio.goodlabs.kafka.kestrel.domain.identity.ActionId,Action>();for(int i=0;i<a.length;i++)all.put(studio.goodlabs.kafka.kestrel.domain.identity.ActionId.generated(i+1),a[i]);return all;}
    private static void control(Map<studio.goodlabs.kafka.kestrel.domain.identity.ActionId,Action> a,ControlLaneReport.Receipt... r){ControlLaneAdmission.validate("topic",Map.of("tx","input"),a,List.of(r));}
    static void controlLane(){
        var a=actions(new AwaitAssignment(List.of("c","d"),2,1000),new BindPartition("c","p"),new QueueProduce("w",List.of(new ActorWorkload.Record(new Bound("p"),"v"))),new NoAcks("w",100),new AwaitAcks("w",1000),new AwaitValues("c",List.of("v"),1000),new CheckRevocations("c"),new FinalizedFeature("f",1000),new ProcessOne("tx","out",1000),new ProduceAttempt("w",new ActorWorkload.Record(new Bound("p"),"x"),1000,0));
        var assignment=new ControlLaneReport.Assignment(ActionId.generated(1),List.of(new ControlLaneReport.Member("c",List.of(1)),new ControlLaneReport.Member("d",List.of(0))));
        var binding=new ControlLaneReport.PartitionBinding(ActionId.generated(2),"c","p",List.of(1));
        var quiet=new ControlLaneReport.Quiet(ActionId.generated(4),"w",100_000_000,0);
        var ack=new ControlLaneReport.Acknowledged(ActionId.generated(5),"w",List.of(new ControlLaneReport.Ack(1,0,"v","")));
        var values=new ControlLaneReport.Values(ActionId.generated(6),"c",List.of("v"),List.of());
        var revokes=new ControlLaneReport.Revocations(ActionId.generated(7),"c",List.of(List.of(1)));
        var feature=new ControlLaneReport.Feature(ActionId.generated(8),"f",1);
        var processed=new ControlLaneReport.Processed(ActionId.generated(9),"tx","input",0,0,"in","topic",0,1,"out");
        var good=List.<ControlLaneReport.Receipt>of(assignment,binding,quiet,ack,values,revokes,feature,processed);
        pass(()->{if(!ControlLaneAdmission.validate("topic",Map.of("tx","input"),a,good).equals(Map.of(ActionId.generated(10),1)))throw new AssertionError("wrong bound partition");new ControlLaneReport(good);});
        for(int i=0;i<good.size();i++){var missing=new ArrayList<>(good);missing.remove(i);reject(()->ControlLaneAdmission.validate("topic",Map.of("tx","input"),a,missing));}
        reject(()->control(a,assignment,binding,new ControlLaneReport.Quiet(ActionId.generated(4),"w",99_999_999,0),ack,values,revokes,feature,processed));
        // a send that completed during the interval is an honest observation: admitted here, judged by the definition (ActionAnswerOracle.NoCompletion)
        pass(()->control(a,assignment,binding,new ControlLaneReport.Quiet(ActionId.generated(4),"w",1_000_000,1),ack,values,revokes,feature,processed));
        reject(()->control(a,assignment,binding,quiet,new ControlLaneReport.Acknowledged(ActionId.generated(5),"w",List.of(new ControlLaneReport.Ack(0,0,"v",""))),values,revokes,feature,processed));
        reject(()->control(a,new ControlLaneReport.Assignment(ActionId.generated(1),List.of(new ControlLaneReport.Member("c",List.of(1)),new ControlLaneReport.Member("d",List.of(1)))),binding,quiet,ack,values,revokes,feature,processed));
        // what the member consumed, the errors it saw and the callbacks it was told of are honest observations: admitted here for their shape, judged by the definition
        // (ActionAnswerOracle.ValuesReceived and Revocations), never by this admission
        pass(()->control(a,assignment,binding,quiet,ack,new ControlLaneReport.Values(ActionId.generated(6),"c",List.of("v"),List.of("unexpected")),revokes,feature,processed));
        pass(()->control(a,assignment,binding,quiet,ack,values,new ControlLaneReport.Revocations(ActionId.generated(7),"c",List.of(List.of(0))),feature,processed));
        reject(()->control(a,assignment,binding,quiet,ack,values,new ControlLaneReport.Revocations(ActionId.generated(7),"other",List.of(List.of(1))),feature,processed));
        reject(()->control(a,assignment,binding,quiet,ack,values,new ControlLaneReport.Revocations(ActionId.generated(7),"c",List.of(List.of())),feature,processed));
        reject(()->control(a,new ControlLaneReport.Assignment(ActionId.generated(1),List.of(new ControlLaneReport.Member("c",List.of(1)))),binding,quiet,ack,values,revokes,feature,processed));
        reject(()->control(a,assignment,binding,quiet,ack,values,revokes,new ControlLaneReport.Feature(ActionId.generated(8),"g",1),processed));
        reject(()->control(a,assignment,binding,quiet,ack,values,revokes,feature,new ControlLaneReport.Processed(ActionId.generated(9),"tx","other",0,0,"in","topic",0,1,"out")));
        reject(()->control(a,assignment,binding,ack,quiet,values,revokes,feature,processed));
        reject(()->new ControlLaneReport(List.of(ack,ack)));
    }
    static void fetch(){
        var a=actions(new WireMetadata("r","topic",12,1000),new WirePartitionRead("r",0,PartitionReadOperation.FETCH,13,-1,1000,Optional.of(ActionRef.generated(1)),0),new WirePartitionRead("r",0,PartitionReadOperation.FETCH,16,-1,1000),new WirePartitionRead("r",0,PartitionReadOperation.FETCH,16,-1,1000));
        String id="1".repeat(32),other="2".repeat(32);
        var meta=new ProtocolExchangeReport.Metadata("r",ActionId.generated(1),"topic",0,List.of(),List.of(),id,OptionalInt.empty());
        var retired=new TopicIdFetchReport.Receipt("r",ActionId.generated(2),0,id,100,-1,0,"");
        var fresh=new TopicIdFetchReport.Receipt("r",ActionId.generated(3),0,other,0,Optional.empty());
        var next=new TopicIdFetchReport.Receipt("r",ActionId.generated(4),0,other,0,Optional.empty());
        pass(()->TopicIdFetchAdmission.validate("topic",a,List.of(retired,fresh,next),List.of(meta)));
        reject(()->TopicIdFetchAdmission.validate("topic",a,List.of(retired,fresh),List.of(meta)));
        reject(()->TopicIdFetchAdmission.validate("topic",a,List.of(retired,fresh,next),List.of()));
        reject(()->TopicIdFetchAdmission.validate("topic",a,List.of(new TopicIdFetchReport.Receipt("r",ActionId.generated(2),0,other,100,-1,0,""),fresh,next),List.of(meta)));
        reject(()->TopicIdFetchAdmission.validate("topic",a,List.of(retired,fresh,new TopicIdFetchReport.Receipt("r",ActionId.generated(4),0,id,0,Optional.empty())),List.of(meta)));
        reject(()->TopicIdFetchAdmission.validate("topic",a,List.of(retired,new TopicIdFetchReport.Receipt("r",ActionId.generated(3),0,other,0,0,0,""),next),List.of(meta)));
    }
    static void namedReads(){
        var iso=ReadIsolation.READ_COMMITTED;
        var a=actions(new ReadValuesWindow(0,iso,1000,"log"));
        ActorReadReport.Read window=new ActorReadReport.Read(ActionId.generated(1),ActorReadReport.Kind.READ_WINDOW,iso,1000,List.of(new ActorReadReport.ObservedRecord("topic",0,0,null,"a"),new ActorReadReport.ObservedRecord("topic",0,1,null,"b")));
        // a window that names a witness has the receipt every window has, keyed by its action
        pass(()->ActorReadAdmission.validate("topic",a,List.of(window)));
        // a window carries the same temporal evidence whether or not it names a witness: a snapshot returned at once is not a window read for its duration
        reject(()->ActorReadAdmission.validate("topic",a,List.of(new ActorReadReport.Read(ActionId.generated(1),ActorReadReport.Kind.READ_WINDOW,iso,999,List.of()))));
        // which values the window shows is not the request's: admission checks only its scope
        pass(()->ActorReadAdmission.validate("topic",a,List.of(new ActorReadReport.Read(ActionId.generated(1),ActorReadReport.Kind.READ_WINDOW,iso,1000,List.of(new ActorReadReport.ObservedRecord("topic",0,0,null,"b"))))));
        reject(()->ActorReadAdmission.validate("topic",a,List.of(new ActorReadReport.Read(ActionId.generated(1),ActorReadReport.Kind.READ_WINDOW,iso,1000,List.of(new ActorReadReport.ObservedRecord("other",0,0,null,"a"))))));
        var p=new TopicPartition("topic",0);
        var q=new StateQuery.LogRead(p,10,iso);var records=List.of(new StateValue.LogRecord(0,null,"a".getBytes(StandardCharsets.UTF_8)),new StateValue.LogRecord(1,null,"b".getBytes(StandardCharsets.UTF_8)));
        var complete=StateSnapshot.unordered(q,new StateValue.LogValue(0,2,records,true),"test");var incomplete=StateSnapshot.unordered(q,new StateValue.LogValue(0,2,records,false),"test");
        var oracle=new ActorReadOracle(List.of(new ActorReadOracle.Log(ActionRef.generated(1),iso,"topic",0,"log")));
        var report=new ActorReadReport(List.of(window));
        pass(()->{if(!oracle.evaluate(new Evidence(List.of(),Map.of("log",complete),Optional.of(report))).passed())throw new AssertionError("matching witness failed");});
        pass(()->{var r=new ActorReadReport(List.of(new ActorReadReport.Read(ActionId.generated(1),ActorReadReport.Kind.READ_WINDOW,iso,1000,List.of(new ActorReadReport.ObservedRecord("topic",0,0,null,"a")))));if(oracle.evaluate(new Evidence(List.of(),Map.of("log",complete),Optional.of(r))).passed())throw new AssertionError("mismatch passed");});
        reject(()->oracle.evaluate(new Evidence(List.of(),Map.of(),Optional.of(report))));
        reject(()->oracle.evaluate(new Evidence(List.of(),Map.of("log",incomplete),Optional.of(report))));
    }
    public static void main(String[] args){controlLane();fetch();namedReads();System.out.println("PASS "+checks+" control-lane, Fetch and independent named-read checks");}
}
