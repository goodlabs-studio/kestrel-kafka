// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.fault.*;

class AdminExchangeCatalogueTest {
    @Test void validationOnlyUsesExactControllerRequestsAndIndependentMutationControls() {
        var entry=Catalogue.instantiate("admin.validate-only", "1", Map.of());
        var actions=entry.actorWorkload().orElseThrow().operations().stream().filter(TopicAdmin.class::isInstance).map(TopicAdmin.class::cast).toList();
        assertEquals(List.of(7,7,7,7,3,3,3,4,1,4,1,4),actions.stream().map(a->a.version().orElseThrow()).toList());
        assertEquals(AdminRoute.DIRECT_CONTROLLER,actions.get(2).route());
        assertTrue(actions.get(0).validateOnly());
        assertFalse(actions.get(3).validateOnly());
        assertTrue(actions.get(4).validateOnly());
        assertFalse(actions.get(5).validateOnly());
        assertTrue(actions.get(8).validateOnly());
        assertFalse(actions.get(10).validateOnly());
        assertTrue(entry.scenario().assertions().stream().anyMatch(StateInvariantOracle.class::isInstance));
    }
    @Test void invalidModesDoNotBecomeNativeRequestsOrMutations() {
        var resource=new TopicAdminResource("orders",1,"","",0);
        assertThrows(IllegalArgumentException.class,()->new TopicAdmin("a",TopicAdminKind.EXPAND,List.of(resource),20000,false,AdminRoute.CONTROLLER,OptionalInt.empty()));
        assertThrows(IllegalArgumentException.class,()->new TopicAdmin("a",TopicAdminKind.DELETE,List.of(new TopicAdminResource("orders",0,"","",0)),20000,true,AdminRoute.NATIVE,OptionalInt.empty()));
        assertThrows(IllegalArgumentException.class,()->new TopicAdmin("a",TopicAdminKind.EXPAND,List.of(resource),20000,false,AdminRoute.CONTROLLER,OptionalInt.of(7)));
    }
    @Test void eachScopedRetryHasASeparateDecoyAndTargetEvidenceWindow() {
        var entry=Catalogue.instantiate(AdminExchangeCatalogue.RETRY,"2",Map.of());
        var windows=entry.scenario().assertions().stream().filter(FaultApplicationWindowOracle.class::isInstance).map(FaultApplicationWindowOracle.class::cast).toList();
        assertEquals(6,windows.size());
        for(int i=0;i<6;i+=2){
            assertEquals(0,windows.get(i).exactly());
            assertEquals(2,windows.get(i+1).exactly());
            assertEquals(windows.get(i).throughWitness(),windows.get(i+1).afterWitness());
        }
        var faults=entry.scenario().steps().stream().filter(Step.Inject.class::isInstance).map(Step.Inject.class::cast).map(Step.Inject::rule).toList();
        assertEquals(3,faults.size());
        assertTrue(faults.stream().allMatch(f->f.selector().occurrence().times()==2 && f.phase()==RequestPhase.BEFORE_APPLY && f.selector().topic().isPresent()));
        assertTrue(entry.actorWorkload().orElseThrow().operations().stream().filter(TopicAdmin.class::isInstance).map(TopicAdmin.class::cast).allMatch(a->a.actor().equals("admin") && a.route()==AdminRoute.NATIVE));
    }
}
