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
    @Test void negativeCommitAssertionRequiresIdentityAndIntent() {
        var oracle=new TransactionRequestOracle(KafkaApiKey.of(26),"txn",Optional.of(true),"",0,0,Optional.empty(),0);
        assertTrue(oracle.evaluate(evidence(request(1,"txn",Optional.of(false)),request(2,"other",Optional.of(true)))).passed());
        assertFalse(oracle.evaluate(evidence(request(1,"txn",Optional.of(true)))).passed());
        assertThrows(AssertionEvidenceException.class,()->oracle.evaluate(evidence(request(1,null,Optional.of(false)))));
        assertThrows(AssertionEvidenceException.class,()->oracle.evaluate(evidence(request(1,"txn",Optional.empty()))));
    }
}
