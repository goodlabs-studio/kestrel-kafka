// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.host.internal;

import studio.goodlabs.kafka.kestrel.definition.internal.DefinitionEncoder;
import studio.goodlabs.kafka.kestrel.definition.internal.ActorWorkloadCodec;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import java.util.Map;

class OutstandingRequestReportsTest {
    @Test void memberReceiptsAreCompleteAndBoundToTheDeclaredAction(){
        var p=RemoteProto.ActorWorkload.newBuilder().addActions(RemoteProto.ActorAction.newBuilder().setMemberRequest(RemoteProto.ActorMemberRequest.newBuilder().setActor("a").setOperation(RemoteProto.MemberOperation.MEMBER_OPERATION_HEARTBEAT).setMemberActor("a").setGenerationActor("a").setExpectedError(25).setTimeoutMillis(1000))).build();
        var r=RemoteProto.ActorMemberReceipt.newBuilder().setStart(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setOrdinal(1)).setMember("member").setGeneration(2).setErrorCode(25).build();
        var a=RemoteProto.ActorObservation.newBuilder().setActor("a").addMemberReceipts(r).build();
        assertDoesNotThrow(()->OutstandingRequestReports.validate(p,a));
        assertThrows(RuntimeException.class,()->OutstandingRequestReports.validate(p,a.toBuilder().clearMemberReceipts().build()));
        assertThrows(RuntimeException.class,()->OutstandingRequestReports.validate(p,a.toBuilder().addMemberReceipts(r).build()));
        assertThrows(RuntimeException.class,()->OutstandingRequestReports.validate(p,a.toBuilder().setMemberReceipts(0,r.toBuilder().clearGeneration()).build()));
        assertThrows(RuntimeException.class,()->OutstandingRequestReports.validate(p,a.toBuilder().setMemberReceipts(0,r.toBuilder().clearErrorCode()).build()));
        assertThrows(RuntimeException.class,()->OutstandingRequestReports.validate(p,a.toBuilder().setMemberReceipts(0,r.toBuilder().setErrorCode(0)).build()));
        assertThrows(RuntimeException.class,()->OutstandingRequestReports.validate(p,a.toBuilder().setMemberReceipts(0,r.toBuilder().setStart(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setOrdinal(2))).build()));
    }
    @Test void rawReceiptsRequireActualBoundedExclusiveOutcome(){
        var p=RemoteProto.ActorWorkload.newBuilder().addActions(RemoteProto.ActorAction.newBuilder().setStartRawProduce(RemoteProto.ActorStartRawProduce.newBuilder().setActor("a").setPartition(0).setValue("A").setRequestMillis(2000).setTimeoutMillis(5000))).addActions(RemoteProto.ActorAction.newBuilder().setAwaitRawProduce(RemoteProto.ActorAwaitRawProduce.newBuilder().setActor("a").setStart(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setOrdinal(1)).setResponseError(7).setDisconnectWitnessMillis(10000))).build();
        var r=RemoteProto.ActorRawProduceReceipt.newBuilder().setStart(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setOrdinal(1)).setResponseError(7).setPeerClosed(false).setDisconnectsBefore(0).setDisconnectsObserved(0).setDisconnectsAfter(0).setElapsedMillis(20).build();
        var a=RemoteProto.ActorObservation.newBuilder().setActor("a").addRawProduceReceipts(r).build();
        assertDoesNotThrow(()->OutstandingRequestReports.validate(p,a));
        assertDoesNotThrow(()->OutstandingRequestReports.validate(p,a.toBuilder().setRawProduceReceipts(0,r.toBuilder().clearResponseError().setPeerClosed(true).setDisconnectsObserved(1).setDisconnectsAfter(1)).build()));
        assertThrows(RuntimeException.class,()->OutstandingRequestReports.validate(p,a.toBuilder().clearRawProduceReceipts().build()));
        assertThrows(RuntimeException.class,()->OutstandingRequestReports.validate(p,a.toBuilder().addRawProduceReceipts(r).build()));
        assertThrows(RuntimeException.class,()->OutstandingRequestReports.validate(p,a.toBuilder().setRawProduceReceipts(0,r.toBuilder().setElapsedMillis(5000)).build()));
        assertThrows(RuntimeException.class,()->OutstandingRequestReports.validate(p,a.toBuilder().setRawProduceReceipts(0,r.toBuilder().clearPeerClosed()).build()));
        assertThrows(RuntimeException.class,()->OutstandingRequestReports.validate(p,a.toBuilder().setRawProduceReceipts(0,r.toBuilder().setPeerClosed(true)).build()));
        assertThrows(RuntimeException.class,()->OutstandingRequestReports.validate(p,a.toBuilder().setRawProduceReceipts(0,r.toBuilder().setDisconnectsAfter(1)).build()));
        assertThrows(RuntimeException.class,()->OutstandingRequestReports.validate(p,a.toBuilder().setRawProduceReceipts(0,r.toBuilder().setResponseError(6)).build()));
    }
    @Test void everyNewDefinitionRoundTripsAndBindsNewFields(){
        for(var id:java.util.List.of("consumer.late-join-after-removal","consumer.retired-generation-late-heartbeat","produce.inflight-backend-disconnect")){
            var entry=Catalogue.instantiate(id,Catalogue.list().stream().filter(e->e.id().equals(id)).findFirst().orElseThrow().revision(),Map.of());var d=DefinitionEncoder.definition(entry);
            assertEquals(entry.actorWorkload().orElseThrow(),ActorWorkloadCodec.decode(d.getWorkload().getActorPlan()));
            assertDoesNotThrow(()->RemoteScenarios.toPlan(d,true));
            var changed=d.toBuilder();boolean found=false;
            for(var a:changed.getWorkloadBuilder().getActorPlanBuilder().getActionsBuilderList()){
                if(a.hasMemberRequest()){a.getMemberRequestBuilder().setTimeoutMillis(19000);found=true;break;}
                if(a.hasStartRawProduce()){a.getStartRawProduceBuilder().setTimeoutMillis(4900);found=true;break;}
            }
            assertTrue(found);assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(changed.build()));
            var assertion=d.toBuilder();found=false;
            for(var a:assertion.getAssertionsBuilderList()){
                if(a.hasHeldMemberResponse()){a.getHeldMemberResponseBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setOrdinal(99));found=true;break;}
                if(a.hasRawDisconnect()){a.getRawDisconnectBuilder().setTimeoutMillis(4900);found=true;break;}
            }
            assertTrue(found);assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(assertion.build()));
        }
    }
}
