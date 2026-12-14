// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.assertion;

import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import org.junit.jupiter.api.Test;
import java.time.Instant;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
import static org.junit.jupiter.api.Assertions.*;

class CoordinatorDiscoveryOracleTest {
    private static EventId id(long n){return new EventId("e"+n);}
    private static RequestId req(long n){return new RequestId("r"+n);}
    private static ScenarioEvent.RequestObserved request(long n,int api,int version,int node,int kind,List<String> keys,boolean truncated,boolean ambiguous){
        return new ScenarioEvent.RequestObserved(id(n),n,Instant.EPOCH,req(n),KafkaApiKey.of(api),(short)version,node,List.of(),false,Optional.empty(),Optional.empty(),Optional.empty(),OptionalInt.empty(),ambiguous,Optional.empty(),OptionalInt.empty(),api==10?RequestDetails.ofCoordinatorKeys(new CoordinatorKeys(OptionalInt.of(kind),keys,truncated)):RequestDetails.NONE,Optional.empty());
    }
    private static ScenarioEvent.ResponseWritten answer(long n,long request,ResponseErrors errors){return new ScenarioEvent.ResponseWritten(id(n),n,Instant.EPOCH,req(request),Optional.empty(),Optional.of(errors),OptionalInt.empty(),Optional.empty(),Optional.of(id(request)));}
    private static ResponseErrors top(int code){return new ResponseErrors(Optional.of(KafkaErrorCode.of(code)),List.of(),false);}
    private static ResponseErrors batch(List<String> keys,List<Integer> codes){var entities=new ArrayList<ResponseErrors.EntityError>();for(int i=0;i<keys.size();i++)entities.add(new ResponseErrors.EntityError(new ResponseErrors.Entity.CoordinatorKey(keys.get(i)),KafkaErrorCode.of(codes.get(i)),Optional.empty()));return new ResponseErrors(Optional.empty(),entities,false);}
    private static StateSnapshot state(long frontier,int txn){return new StateSnapshot(new StateQuery.Topology(Set.of(),Set.of("same","a","b","c"),Set.of("same")),new StateAnswer.Present(new StateValue.TopologyValue(List.of(0,1),List.of(),List.of(new StateValue.GroupCoordinator("same",0),new StateValue.GroupCoordinator("a",0),new StateValue.GroupCoordinator("b",1),new StateValue.GroupCoordinator("c",1)),List.of(new StateValue.TransactionCoordinator("same",txn)))),OptionalLong.of(frontier),ConsistencyGuarantee.AT_LEAST_FRONTIER,"test");}
    private static CoordinatorDiscoveryReport.Lookup scalar(int node){return new CoordinatorDiscoveryReport.Lookup("probe",ActionId.generated(1),CoordinatorKind.TRANSACTION,3,1,List.of(),List.of(new CoordinatorDiscoveryReport.Key("same",0,node,"broker:"+(9000+node))));}
    private static Evidence evidence(List<ScenarioEvent> events,CoordinatorDiscoveryReport report){return new Evidence(events,Map.of("before",state(0,1),"after",state(events.size(),1)),Optional.of(report));}
    private static List<ScenarioEvent> scalarTrace(){return new ArrayList<>(List.of(request(1,10,3,0,1,List.of("same"),false,false),answer(2,1,top(0))));}
    @Test void scalarLookupRequiresActualNamespacePlacementAndResponse(){
        var oracle=new CoordinatorLookupOracle("probe",ActionRef.generated(1),"before","after",CoordinatorKind.TRANSACTION,3,List.of(new CoordinatorKey("same",0)),Optional.empty());
        var report=new CoordinatorDiscoveryReport(List.of(scalar(1)),List.of());
        assertTrue(oracle.evaluate(evidence(scalarTrace(),report)).passed());
        assertFalse(oracle.evaluate(evidence(scalarTrace(),new CoordinatorDiscoveryReport(List.of(scalar(0)),List.of()))).passed());
        var wrong=scalarTrace();wrong.set(0,request(1,10,3,0,0,List.of("same"),false,false));assertFalse(oracle.evaluate(evidence(wrong,report)).passed());
        var truncated=scalarTrace();truncated.set(0,request(1,10,3,0,1,List.of("same"),true,false));assertThrows(AssertionEvidenceException.class,()->oracle.evaluate(evidence(truncated,report)));
        var ambiguous=scalarTrace();ambiguous.set(0,request(1,10,3,0,1,List.of("same"),false,true));assertThrows(AssertionEvidenceException.class,()->oracle.evaluate(evidence(ambiguous,report)));
        assertThrows(AssertionEvidenceException.class,()->oracle.evaluate(evidence(scalarTrace().subList(0,1),report)));
        var wrongCode=scalarTrace();wrongCode.set(1,answer(2,1,top(15)));assertFalse(oracle.evaluate(evidence(wrongCode,report)).passed());
        var retry=new CoordinatorDiscoveryReport.Lookup("probe",ActionId.generated(1),CoordinatorKind.TRANSACTION,3,2,List.of(15),scalar(1).keys());
        var retryTrace=List.<ScenarioEvent>of(request(1,10,3,0,1,List.of("same"),false,false),answer(2,1,top(15)),request(3,10,3,0,1,List.of("same"),false,false),answer(4,3,top(0)));
        assertTrue(oracle.evaluate(evidence(retryTrace,new CoordinatorDiscoveryReport(List.of(retry),List.of()))).passed());
        assertFalse(oracle.evaluate(evidence(retryTrace,report)).passed());
    }
    @Test void mixedBatchCannotSubstituteAnotherKeysResult(){
        var keys=List.of("a","b","c");var codes=List.of(0,15,0);
        var expected=List.of(new CoordinatorKey("a",0),new CoordinatorKey("b",15),new CoordinatorKey("c",0));
        var oracle=new CoordinatorLookupOracle("probe",ActionRef.generated(1),"before","after",CoordinatorKind.GROUP,4,expected,Optional.empty());
        var lookup=new CoordinatorDiscoveryReport.Lookup("probe",ActionId.generated(1),CoordinatorKind.GROUP,4,1,List.of(),List.of(new CoordinatorDiscoveryReport.Key("a",0,0,"a:9000"),new CoordinatorDiscoveryReport.Key("b",15,-1,""),new CoordinatorDiscoveryReport.Key("c",0,1,"c:9001")));
        var report=new CoordinatorDiscoveryReport(List.of(lookup),List.of());
        var trace=new ArrayList<ScenarioEvent>(List.of(request(1,10,4,0,0,keys,false,false),answer(2,1,batch(keys,codes))));
        assertTrue(oracle.evaluate(evidence(trace,report)).passed());
        trace.set(1,answer(2,1,batch(keys,List.of(15,0,0))));assertFalse(oracle.evaluate(evidence(trace,report)).passed());
        trace.set(1,answer(2,1,batch(List.of("c","b","a"),codes)));assertFalse(oracle.evaluate(evidence(trace,report)).passed());
        trace.set(1,answer(2,1,batch(List.of("a","b"),List.of(0,15))));assertFalse(oracle.evaluate(evidence(trace,report)).passed());
        assertThrows(IllegalArgumentException.class,()->new CoordinatorDiscoveryReport.Key("b",15,1,"c:9001"));
        assertThrows(IllegalArgumentException.class,()->new CoordinatorDiscoveryReport(List.of(lookup,lookup),List.of()));
    }
    @Test void boundInitMustActuallyUseSelectedBrokerAndReceiveItsCode(){
        var oracle=new CoordinatorInitOracle("probe",ActionRef.generated(2),"before","after",ActionRef.generated(1),"same",CoordinatorRoute.OTHER,16);
        var init=new CoordinatorDiscoveryReport.Init("probe",ActionId.generated(2),ActionId.generated(1),"same",0,16,"broker:9000");
        var report=new CoordinatorDiscoveryReport(List.of(scalar(1)),List.of(init));
        var trace=new ArrayList<ScenarioEvent>(List.of(request(1,22,1,0,0,List.of(),false,false),answer(2,1,top(16))));
        assertTrue(oracle.evaluate(evidence(trace,report)).passed());
        trace.set(0,request(1,22,1,1,0,List.of(),false,false));assertFalse(oracle.evaluate(evidence(trace,report)).passed());
        trace.set(0,request(1,22,3,0,0,List.of(),false,false));assertFalse(oracle.evaluate(evidence(trace,report)).passed());
        trace.set(0,request(1,22,1,0,0,List.of(),false,false));trace.set(1,answer(2,1,top(0)));assertFalse(oracle.evaluate(evidence(trace,report)).passed());
        var wrong=new CoordinatorDiscoveryReport.Init("probe",ActionId.generated(2),ActionId.generated(1),"same",0,16,"broker:9001");assertFalse(oracle.evaluate(evidence(trace,new CoordinatorDiscoveryReport(List.of(scalar(1)),List.of(wrong)))).passed());
        var moved=new StateInvariantOracle("moved",List.of(new StateInvariant.CoordinatorChanged(studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKind.TRANSACTION,"same","before","after")));assertFalse(moved.evaluate(evidence(trace,report)).passed());assertTrue(moved.evaluate(new Evidence(trace,Map.of("before",state(0,1),"after",state(2,0)),Optional.empty())).passed());
        var bundle=new WorkloadObservationBundle(List.of(report));assertEquals(report,new Evidence(trace,Map.of(),Optional.of(bundle)).workload(CoordinatorDiscoveryReport.class));
        assertThrows(IllegalArgumentException.class,()->new WorkloadObservationBundle(List.of(report,report)));
    }
    @Test void groupBindingRequiresTheActualSuccessfulEntryAndIndependentPlacement(){
        var lookup=new CoordinatorDiscoveryReport.Lookup("probe",ActionId.generated(1),CoordinatorKind.GROUP,4,1,List.of(),List.of(new CoordinatorDiscoveryReport.Key("a",0,0,"a:9000"),new CoordinatorDiscoveryReport.Key("b",15,-1,""),new CoordinatorDiscoveryReport.Key("c",0,1,"c:9001")));
        var good=new CoordinatorDiscoveryReport.GroupBinding("member",ActionId.generated(2),"probe",ActionId.generated(1),"c",1,"c:9001");
        var oracle=new GroupBindingOracle("member",ActionRef.generated(2),"probe",ActionRef.generated(1),"c",1,"before","after");
        assertTrue(oracle.evaluate(evidence(List.of(),new CoordinatorDiscoveryReport(List.of(lookup),List.of(),List.of(good)))).passed());
        var wrong=new CoordinatorDiscoveryReport.GroupBinding("member",ActionId.generated(2),"probe",ActionId.generated(1),"c",1,"a:9000");
        assertFalse(oracle.evaluate(evidence(List.of(),new CoordinatorDiscoveryReport(List.of(lookup),List.of(),List.of(wrong)))).passed());
        var failed=new CoordinatorDiscoveryReport.GroupBinding("member",ActionId.generated(2),"probe",ActionId.generated(1),"b",1,"c:9001");
        assertFalse(new GroupBindingOracle("member",ActionRef.generated(2),"probe",ActionRef.generated(1),"b",1,"before","after").evaluate(evidence(List.of(),new CoordinatorDiscoveryReport(List.of(lookup),List.of(),List.of(failed)))).passed());
        assertThrows(AssertionEvidenceException.class,()->oracle.evaluate(evidence(List.of(),new CoordinatorDiscoveryReport(List.of(lookup),List.of()))));
        assertThrows(IllegalArgumentException.class,()->new CoordinatorDiscoveryReport(List.of(lookup),List.of(),List.of(good,good)));
        assertTrue(new StateInvariantOracle("placed",List.of(new StateInvariant.CoordinatorIs(studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKind.GROUP,"b",1,List.of("before","after")))).evaluate(evidence(List.of(),new CoordinatorDiscoveryReport(List.of(lookup),List.of()))).passed());
        assertFalse(new StateInvariantOracle("placed",List.of(new StateInvariant.CoordinatorIs(studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKind.GROUP,"b",0,List.of("before","after")))).evaluate(evidence(List.of(),new CoordinatorDiscoveryReport(List.of(lookup),List.of()))).passed());
    }
    @Test void setupPlacementNeedsActualUnambiguousGroupAndDestination(){
        var q=GroupPlacement.request("a").query();
        var good=StateSnapshot.unordered(q,new StateValue.TopologyValue(List.of(0,1),List.of(),List.of(new StateValue.GroupCoordinator("a",0))),"test");
        assertEquals(0,GroupPlacement.current(good,"a",1));
        assertThrows(IllegalArgumentException.class,()->GroupPlacement.current(good,"a",2));
        assertThrows(IllegalArgumentException.class,()->GroupPlacement.current(good,"b",1));
        var duplicate=StateSnapshot.unordered(q,new StateValue.TopologyValue(List.of(0,1),List.of(),List.of(new StateValue.GroupCoordinator("a",0),new StateValue.GroupCoordinator("a",1))),"test");
        assertThrows(IllegalArgumentException.class,()->GroupPlacement.current(duplicate,"a",1));
        var bad=StateSnapshot.unordered(q,new StateValue.TopologyValue(List.of(0,0,1),List.of(),List.of(new StateValue.GroupCoordinator("a",0))),"test");
        assertThrows(IllegalArgumentException.class,()->GroupPlacement.current(bad,"a",1));
    }
    @Test void transactionPlacementMustUseItsOwnNamespaceAndRejectInvalidSetup(){
        var q=GroupPlacement.transactionRequest("same").query();
        var groupOnly=new StateValue.TopologyValue(List.of(0,1),List.of(),List.of(new StateValue.GroupCoordinator("same",0)));
        var both=new StateValue.TopologyValue(List.of(0,1),List.of(),List.of(),List.of(new StateValue.TransactionCoordinator("same",1)));
        var snapshot=new StateSnapshot(q,new StateAnswer.Present(both),OptionalLong.empty(),ConsistencyGuarantee.UNORDERED,"test");
        assertEquals(1,GroupPlacement.currentTransaction(snapshot,"same",0));
        assertThrows(IllegalArgumentException.class,()->GroupPlacement.currentTransaction(snapshot,"same",2));
        assertThrows(IllegalArgumentException.class,()->GroupPlacement.currentTransaction(snapshot,"other",0));
        assertThrows(IllegalArgumentException.class,()->GroupPlacement.currentTransaction(new StateSnapshot(GroupPlacement.request("same").query(),new StateAnswer.Present(groupOnly),OptionalLong.empty(),ConsistencyGuarantee.UNORDERED,"test"),"same",0));
        assertThrows(IllegalArgumentException.class,()->new StateValue.TopologyValue(List.of(0,1),List.of(),List.of(),List.of(new StateValue.TransactionCoordinator("same",0),new StateValue.TransactionCoordinator("same",1))));
        var oracle=new StateInvariantOracle("placed",List.of(new StateInvariant.CoordinatorIs(studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKind.TRANSACTION,"same",1,List.of("before","after"))));
        assertTrue(oracle.evaluate(new Evidence(List.of(),Map.of("before",state(0,1),"after",state(0,1)),Optional.empty())).passed());
        assertFalse(oracle.evaluate(new Evidence(List.of(),Map.of("before",state(0,1),"after",state(0,0)),Optional.empty())).passed());
        var place=new studio.goodlabs.kafka.kestrel.domain.scenario.Step.PlaceTransactionCoordinator("same",1);
        var start=new studio.goodlabs.kafka.kestrel.domain.scenario.Step.StartWorkload();var finish=new studio.goodlabs.kafka.kestrel.domain.scenario.Step.AwaitWorkload();
        assertTrue(studio.goodlabs.kafka.kestrel.domain.scenario.Steps.problem(List.of(place,start,finish)).isEmpty());
        assertTrue(studio.goodlabs.kafka.kestrel.domain.scenario.Steps.problem(List.of(start,place,finish)).isPresent());
        assertThrows(IllegalArgumentException.class,()->new studio.goodlabs.kafka.kestrel.domain.scenario.Step.PlaceTransactionCoordinator("same",-1));
    }
}
