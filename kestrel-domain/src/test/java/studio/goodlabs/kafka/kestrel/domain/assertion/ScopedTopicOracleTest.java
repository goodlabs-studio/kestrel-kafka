// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import java.util.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
class ScopedTopicOracleTest {
    private final ScopedTopicOracle oracle=new ScopedTopicOracle("writer",ActionRef.generated(3),Map.of("allowed",0,"denied",29));
    private Evidence evidence(Map<String,Integer> metadata,Map<String,Integer> produce){return new Evidence(List.of(),Map.of(),Optional.of(new ScopedTopicReport(List.of(new ScopedTopicReport.Receipt("writer",ActionId.generated(3),metadata,produce)))));}
    @Test void bothExactVerdictsAreRequired(){assertTrue(oracle.evaluate(evidence(Map.of("allowed",0,"denied",29),Map.of("allowed",0,"denied",29))).passed());}
    @Test void missingAllowedIsNotSuccess(){assertFalse(oracle.evaluate(evidence(Map.of("denied",29),Map.of("allowed",0,"denied",29))).passed());}
    @Test void swappedOrUnexpectedEntityCannotPass(){assertFalse(oracle.evaluate(evidence(Map.of("allowed",29,"denied",0),Map.of("allowed",0,"denied",29))).passed());assertFalse(oracle.evaluate(evidence(Map.of("allowed",0,"denied",29),Map.of("allowed",0,"other",29))).passed());}
    @Test void noReceiptIsNotSuccess(){assertThrows(AssertionEvidenceException.class,()->oracle.evaluate(new Evidence(List.of(),Map.of(),Optional.empty())));}
    @Test void duplicateOrdinalRejected(){var r=new ScopedTopicReport.Receipt("writer",ActionId.generated(3),Map.of("allowed",0),Map.of("allowed",0));assertThrows(IllegalArgumentException.class,()->new ScopedTopicReport(List.of(r,r)));}
}
