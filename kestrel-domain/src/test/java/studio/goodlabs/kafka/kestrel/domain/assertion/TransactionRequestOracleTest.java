// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.time.Instant;
import java.util.*;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import static org.junit.jupiter.api.Assertions.*;

class TransactionRequestOracleTest {
    private static final RuleId RULE=new RuleId("lost");
    private static ScenarioEvent.RequestObserved request(int n,String id,Optional<Boolean> commit) {
        return new ScenarioEvent.RequestObserved(new EventId("e"+n),n,Instant.EPOCH,new RequestId("r"+n),KafkaApiKey.of(26),(short)3,0,List.of(),false,
                id==null?Optional.empty():Optional.of(new ProducerIdentity(42,(short)1,Optional.of(id),List.of(),false)),
                Optional.empty(),Optional.empty(),OptionalInt.empty(),false,Optional.empty(),OptionalInt.empty(),
                commit.map(RequestDetails::ofEndTxn).orElse(RequestDetails.NONE),Optional.empty());
    }
    private static ScenarioEvent.FaultApplied applied(int n,int request) {
        return new ScenarioEvent.FaultApplied(new EventId("e"+n),n,Instant.EPOCH,RULE,new RequestId("r"+request),
                RequestPhase.AFTER_APPLY_BEFORE_RESPONSE,"disconnect",Optional.of(new EventId("e"+request)));
    }
    private static Evidence evidence(ScenarioEvent... events) {return new Evidence(List.of(events),Map.of(),Optional.empty());}
    private static TransactionRequestOracle faultOracle() {
        return new TransactionRequestOracle(KafkaApiKey.of(26),"txn",Optional.of(false),"",1,2,Optional.of(RULE),1);
    }
    @Test void correctFaultAndBoundedCountPass() {
        assertTrue(faultOracle().evaluate(evidence(request(1,"txn",Optional.of(false)),applied(2,1),request(3,"txn",Optional.of(false)))).passed());
    }
    @Test void faultOnDifferentIdentityOrIntentCannotPass() {
        assertFalse(faultOracle().evaluate(evidence(request(1,"other",Optional.of(false)),applied(2,1),request(3,"txn",Optional.of(false)))).passed());
        assertFalse(faultOracle().evaluate(evidence(request(1,"txn",Optional.of(true)),applied(2,1),request(3,"txn",Optional.of(false)))).passed());
    }
    @Test void missingFaultOrExtraRetryCannotPass() {
        assertFalse(faultOracle().evaluate(evidence(request(1,"txn",Optional.of(false)))).passed());
        assertFalse(faultOracle().evaluate(evidence(request(1,"txn",Optional.of(false)),applied(2,1),request(3,"txn",Optional.of(false)),request(4,"txn",Optional.of(false)))).passed());
    }
    private static ScenarioEvent.ResponseWritten response(int n,int request,int code,boolean truncated) {
        var err=studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode.of(code);
        return new ScenarioEvent.ResponseWritten(new EventId("e"+n),n,Instant.EPOCH,new RequestId("r"+request),Optional.of(err),Optional.of(new ResponseErrors(Optional.of(err),List.of(),truncated)),OptionalInt.empty(),Optional.empty(),Optional.of(new EventId("e"+request)));
    }
    @Test void actualAttributedErrorResponseIsMandatoryForFaultErrorContract() {
        var oracle=new TransactionRequestOracle(KafkaApiKey.of(26),"txn",Optional.of(false),"",1,2,Optional.of(RULE),1,"",OptionalInt.of(120));
        var r=request(1,"txn",Optional.of(false)); var f=applied(2,1);
        assertTrue(oracle.evaluate(evidence(r,f,response(3,1,120,false))).passed());
        assertFalse(oracle.evaluate(evidence(r,f)).passed());
        assertFalse(oracle.evaluate(evidence(r,f,response(3,1,0,false))).passed());
        assertFalse(oracle.evaluate(evidence(r,f,response(3,99,120,false))).passed());
        assertThrows(AssertionEvidenceException.class,()->oracle.evaluate(evidence(r,f,response(3,1,120,true))));
        assertThrows(AssertionEvidenceException.class,()->oracle.evaluate(evidence(r,f,response(3,1,120,false),response(4,1,120,false))));
        assertThrows(AssertionEvidenceException.class,()->oracle.evaluate(evidence(r,response(2,1,120,false),applied(3,1))));
    }
    @Test void produceFaultRequiresEveryRequestedPartitionToCarryTheCode() {
        var partition=new PartitionReference(new TopicReference.Resolved("orders"),0);
        var other=new PartitionReference(new TopicReference.Resolved("orders"),1);
        var r=new ScenarioEvent.RequestObserved(new EventId("e1"),1,Instant.EPOCH,new RequestId("r1"),KafkaApiKey.of(0),(short)10,0,List.of(partition),false,
                Optional.of(new ProducerIdentity(42,(short)1,Optional.of("txn"),List.of(),false)),Optional.empty(),Optional.empty(),OptionalInt.empty(),false,Optional.empty(),OptionalInt.of(-1),RequestDetails.NONE,Optional.empty());
        var code=studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode.of(120);
        var correct=new ResponseErrors.EntityError(new ResponseErrors.Entity.Partition(partition),code);
        var wrong=new ResponseErrors.EntityError(new ResponseErrors.Entity.Partition(other),code);
        var oracle=new TransactionRequestOracle(KafkaApiKey.of(0),"txn",Optional.empty(),"",1,1,Optional.of(RULE),1,"",OptionalInt.of(120));
        for(var entities:List.of(List.of(correct),List.of(wrong),List.of(correct,correct),List.<ResponseErrors.EntityError>of())) {
            var answer=new ScenarioEvent.ResponseWritten(new EventId("e3"),3,Instant.EPOCH,new RequestId("r1"),Optional.empty(),Optional.of(new ResponseErrors(Optional.empty(),entities,false)),OptionalInt.empty(),Optional.empty(),Optional.of(new EventId("e1")));
            assertEquals(entities.equals(List.of(correct)),oracle.evaluate(evidence(r,applied(2,1),answer)).passed());
        }
    }
    @Test void negativeCommitAssertionRequiresIdentityAndIntent() {
        var oracle=new TransactionRequestOracle(KafkaApiKey.of(26),"txn",Optional.of(true),"",0,0,Optional.empty(),0);
        assertTrue(oracle.evaluate(evidence(request(1,"txn",Optional.of(false)),request(2,"other",Optional.of(true)))).passed());
        assertFalse(oracle.evaluate(evidence(request(1,"txn",Optional.of(true)))).passed());
        assertThrows(AssertionEvidenceException.class,()->oracle.evaluate(evidence(request(1,null,Optional.of(false)))));
        assertThrows(AssertionEvidenceException.class,()->oracle.evaluate(evidence(request(1,"txn",Optional.empty()))));
    }
}
