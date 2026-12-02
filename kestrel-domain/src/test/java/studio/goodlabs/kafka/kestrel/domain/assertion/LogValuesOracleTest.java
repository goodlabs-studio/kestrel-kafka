// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.nio.charset.StandardCharsets;
import java.util.*;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import static org.junit.jupiter.api.Assertions.*;

class LogValuesOracleTest {
    private static final TopicPartition TP=new TopicPartition("t",0);
    private static final LogValuesOracle ORACLE=new LogValuesOracle("log",TP,List.of("before","after"),Set.of("optional"));
    private static Evidence evidence(boolean complete,String... values) {
        var records=new ArrayList<StateValue.LogRecord>();
        for(int i=0;i<values.length;i++) records.add(new StateValue.LogRecord(i*2L,null,values[i].getBytes(StandardCharsets.UTF_8)));
        return new Evidence(List.of(),Map.of("log",StateSnapshot.unordered(new StateQuery.LogRead(TP,32,ReadIsolation.READ_COMMITTED),new StateValue.LogValue(0,values.length*2L,records,complete),"test")),Optional.empty());
    }
    @Test void optionalRecordMayBePresentOrAbsent() {
        assertTrue(ORACLE.evaluate(evidence(true,"before","optional","after")).passed());
        assertTrue(ORACLE.evaluate(evidence(true,"before","after")).passed());
    }
    @Test void missingDuplicateUnknownAndReorderedRecordsFail() {
        assertFalse(ORACLE.evaluate(evidence(true,"before")).passed());
        assertFalse(ORACLE.evaluate(evidence(true,"before","optional","optional","after")).passed());
        assertFalse(ORACLE.evaluate(evidence(true,"before","unexpected","after")).passed());
        assertFalse(ORACLE.evaluate(evidence(true,"after","before")).passed());
    }
    @Test void incompleteLogIsNotDecidable() {
        assertThrows(AssertionEvidenceException.class,()->ORACLE.evaluate(evidence(false,"before","after")));
    }
}
