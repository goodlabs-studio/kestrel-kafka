// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import java.time.Instant;
import java.util.*;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import static org.junit.jupiter.api.Assertions.*;

class NativeProducerIdentityOracleTest {
    private static final TopicPartition P=new TopicPartition("orders",0);
    private static final PartitionReference REF=new PartitionReference(new TopicReference.Resolved("orders"),0);
    private static final NativeProducerIdentityOracle O=new NativeProducerIdentityOracle(P,"txn-orders","writer",ActionRef.generated(7),"before","after",3);
    private static ScenarioEvent.RequestObserved request(long n,long pid,int epoch,int seq,boolean truncated,String txn){
        return new ScenarioEvent.RequestObserved(new EventId("e"+n),n,Instant.EPOCH,new RequestId("r"+n),KafkaApiKey.of(0),(short)9,0,
            List.of(REF),false,Optional.of(new ProducerIdentity(pid,(short)epoch,Optional.of(txn),List.of(new ProducerIdentity.ProducedBatch(REF,seq)),truncated)),Optional.empty(),Optional.empty(),OptionalInt.empty(),false,Optional.of(new ConnectionId("c")),OptionalInt.of(-1),RequestDetails.NONE,Optional.empty());
    }
    private static StateSnapshot witness(long f){return new StateSnapshot(new StateQuery.PartitionOffsets(Set.of(P)),new StateAnswer.Present(new StateValue.PartitionOffsetsValue(Map.of(P,new StateValue.PartitionOffset(0,f,OptionalLong.empty())))),OptionalLong.of(f),ConsistencyGuarantee.AT_LEAST_FRONTIER,"test");}
    private static Evidence evidence(List<ScenarioEvent> trace,long pid,int epoch,int action){return new Evidence(trace,Map.of("before",witness(0),"after",witness(trace.size())),Optional.of(new NativeProducerIdentityReport(List.of(new NativeProducerIdentityReport.Observation("writer",ActionId.generated(action),pid,epoch)))));}
    private static List<ScenarioEvent> trace(){return new ArrayList<>(List.of(request(1,123,4,0,false,"txn-orders"),request(2,123,4,1,false,"txn-orders"),request(3,123,4,2,false,"txn-orders")));}
    @Test void comparesActualClientIdentityAndExactSequences(){
        assertTrue(O.evaluate(evidence(trace(),123,4,7)).passed());
        assertFalse(O.evaluate(evidence(trace(),124,4,7)).passed());
        assertFalse(O.evaluate(evidence(trace(),123,5,7)).passed());
        assertThrows(AssertionEvidenceException.class,()->O.evaluate(evidence(trace(),123,4,6)));
        var t=trace();t.set(1,request(2,123,4,0,false,"txn-orders"));assertFalse(O.evaluate(evidence(t,123,4,7)).passed());
        t.clear();t.addAll(trace());t.set(1,request(2,124,4,1,false,"txn-orders"));assertFalse(O.evaluate(evidence(t,123,4,7)).passed());
        t.clear();t.addAll(trace());t.set(1,request(2,123,4,1,false,"other"));assertFalse(O.evaluate(evidence(t,123,4,7)).passed());
        t.clear();t.addAll(trace());t.set(1,request(2,123,4,1,true,"txn-orders"));assertThrows(AssertionEvidenceException.class,()->O.evaluate(evidence(t,123,4,7)));
        t.clear();t.addAll(trace());t.add(request(4,123,4,3,false,"txn-orders"));assertFalse(O.evaluate(evidence(t,123,4,7)).passed());
    }
    @Test void missingDuplicateAndInvalidClientEvidenceNeverPasses(){
        assertThrows(AssertionEvidenceException.class,()->O.evaluate(new Evidence(trace(),Map.of("before",witness(0),"after",witness(3)),Optional.empty())));
        var x=new NativeProducerIdentityReport.Observation("writer",ActionId.generated(7),123,4);
        assertThrows(IllegalArgumentException.class,()->new NativeProducerIdentityReport(List.of(x,x)));
        assertThrows(IllegalArgumentException.class,()->new NativeProducerIdentityReport.Observation("writer",ActionId.generated(7),-1,4));
        assertThrows(IllegalArgumentException.class,()->new NativeProducerIdentityReport.Observation("writer",ActionId.generated(7),123,-1));
    }
}
