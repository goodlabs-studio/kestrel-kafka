// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import org.junit.jupiter.api.Test;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.UnknownBodyTag;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
import static org.junit.jupiter.api.Assertions.*;

class ProtocolProbeOracleTest {
    private final ProtocolProbePair action = new ProtocolProbePair("probe",0,9,ProbeRoute.LEADER,"plain","tagged",new UnknownBodyTag(65000,new byte[]{0,-1,3}),20000);
    private final ProtocolProbeOracle oracle = new ProtocolProbeOracle(action.expectation(),ActionRef.generated(2));
    private ProtocolProbeReport.Leg leg(boolean tagged,List<Integer> codes,List<Integer> setup){
        return new ProtocolProbeReport.Leg(0,9,tagged?"tagged":"plain",tagged?"2".repeat(32):"1".repeat(32),tagged?2:1,0,0,"localhost:9000",tagged?Optional.of(action.tag()):Optional.empty(),tagged?"b".repeat(64):"a".repeat(64),setup,List.of(0,0),codes);
    }
    private Evidence evidence(ProtocolProbeReport.Leg p,ProtocolProbeReport.Leg t){return new Evidence(List.of(),Map.of(),Optional.of(new ProtocolProbeReport(List.of(new ProtocolProbeReport.Receipt("probe",ActionId.generated(2),p,t)))));}
    @Test void equivalentFreshExactExchangesPass(){assertTrue(oracle.evaluate(evidence(leg(false,List.of(0),List.of(0)),leg(true,List.of(0),List.of(0)))).passed());}
    @Test void changedVerdictOrSetupFails(){assertFalse(oracle.evaluate(evidence(leg(false,List.of(0),List.of(0)),leg(true,List.of(3),List.of(0)))).passed());assertFalse(oracle.evaluate(evidence(leg(false,List.of(0),List.of(0)),leg(true,List.of(0),List.of(3)))).passed());}
    @Test void swappedOrReusedLegFails(){assertFalse(oracle.evaluate(evidence(leg(true,List.of(0),List.of(0)),leg(false,List.of(0),List.of(0)))).passed());assertFalse(oracle.evaluate(evidence(leg(false,List.of(0),List.of(0)),leg(false,List.of(0),List.of(0)))).passed());}
    @Test void missingOrEmptyEvidenceFailsClosed(){assertThrows(AssertionEvidenceException.class,()->oracle.evaluate(new Evidence(List.of(),Map.of(),Optional.empty())));assertThrows(IllegalArgumentException.class,()->leg(true,List.of(),List.of(0)));}
}
