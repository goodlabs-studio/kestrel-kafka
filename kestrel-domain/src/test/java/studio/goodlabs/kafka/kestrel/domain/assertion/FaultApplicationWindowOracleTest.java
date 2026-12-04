// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.time.Instant;
import java.util.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;

class FaultApplicationWindowOracleTest {
    private static final RuleId RULE=new RuleId("target");
    private static final KafkaApiKey API=KafkaApiKey.of(19);
    private static final TopicPartition P=new TopicPartition("anchor",0);
    private static EventId id(int n){return new EventId("e"+n);}
    private static RequestId req(int n){return new RequestId("r"+n);}
    private static ScenarioEvent.FaultApplied applied(int n,int request){return new ScenarioEvent.FaultApplied(id(n),n,Instant.EPOCH,RULE,req(request),RequestPhase.BEFORE_APPLY,"return-error",Optional.of(id(n-1)));}
    private static StateSnapshot mark(long n){return new StateSnapshot(new StateQuery.PartitionOffsets(Set.of(P)),new StateAnswer.Present(new StateValue.PartitionOffsetsValue(Map.of(P,new StateValue.PartitionOffset(0,0,OptionalLong.empty())))),OptionalLong.of(n),ConsistencyGuarantee.AT_LEAST_FRONTIER,"test");}
    private static Evidence evidence(List<ScenarioEvent> trace){return new Evidence(trace,Map.of("before",mark(0),"decoy",mark(2),"after",mark(trace.size())),Optional.empty());}
    @Test void lateApplicationToDecoyCannotEscapeRequestWindow(){
        var trace=List.<ScenarioEvent>of(request(1,API),request(2,API),applied(3,1),request(4,API));
        var oracle=new FaultApplicationWindowOracle(RULE,API,0,"before","decoy");
        assertFalse(oracle.evaluate(evidence(trace)).passed());
    }
    @Test void exactCountAndApiAreNotInferredFromRuleName(){
        var trace=List.<ScenarioEvent>of(request(1,API),request(2,API),request(3,API),applied(4,3));
        assertTrue(new FaultApplicationWindowOracle(RULE,API,0,"before","decoy").evaluate(evidence(trace)).passed());
        assertTrue(new FaultApplicationWindowOracle(RULE,API,1,"decoy","after").evaluate(evidence(trace)).passed());
        assertFalse(new FaultApplicationWindowOracle(RULE,API,2,"decoy","after").evaluate(evidence(trace)).passed());
        assertThrows(AssertionEvidenceException.class,()->new FaultApplicationWindowOracle(RULE,KafkaApiKey.of(20),1,"decoy","after").evaluate(evidence(trace)));
        assertThrows(AssertionEvidenceException.class,()->new FaultApplicationWindowOracle(RULE,API,1,"decoy","after").evaluate(evidence(List.of(request(1,API),request(2,API),request(3,API),applied(4,99)))));
    }
    private static ScenarioEvent.RequestObserved request(int n,KafkaApiKey api){return new ScenarioEvent.RequestObserved(id(n),n,Instant.EPOCH,req(n),api,(short)7,0,List.of(),false,Optional.empty(),Optional.empty(),Optional.empty(),OptionalInt.empty(),false,Optional.empty(),Optional.empty());}
}
