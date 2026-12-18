// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.host.internal;

import studio.goodlabs.kafka.kestrel.definition.internal.DefinitionEncoder;
import studio.goodlabs.kafka.kestrel.definition.internal.ActorWorkloadCodec;
import org.junit.jupiter.api.Test;
import java.util.Map;
import static org.junit.jupiter.api.Assertions.*;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
class ScopedTopicReportsTest {
    @Test void namedBatchDefinitionRoundTripsAndBindsItsValues() {
        var entry=studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue.instantiate("authorization.scoped-topic-batch","1",Map.of());
        var d=DefinitionEncoder.definition(entry);
        assertEquals(entry.actorWorkload().orElseThrow(),ActorWorkloadCodec.decode(d.getWorkload().getActorPlan()));
        assertDoesNotThrow(()->RemoteScenarios.toPlan(d,true));
        var modified=d.toBuilder();
        modified.getWorkloadBuilder().getActorPlanBuilder().getActionsBuilder(2).getScopedTopicExchangeBuilder().putValues("allowed","different");
        assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(modified.build()));
    }
    @Test void exactNamedReceiptsAreRequired() {
        var plan=RemoteProto.ActorWorkload.newBuilder().addActions(RemoteProto.ActorAction.newBuilder().setId("#1").setScopedTopicExchange(RemoteProto.ActorScopedTopicExchange.newBuilder().setActor("writer").putValues("allowed","ok").putValues("denied","denied").setMetadataTimeoutMillis(60000).setTimeoutMillis(120000))).build();
        var verdicts=ScopedTopicReports.wire(Map.of("allowed",0,"denied",29));
        assertEquals(Map.of("allowed",0,"denied",29),ScopedTopicReports.verdicts(verdicts));
        var receipt=RemoteProto.ActorScopedTopicReceipt.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).addAllMetadata(verdicts).addAllProduce(verdicts).build();
        var owner=RemoteProto.ActorObservation.newBuilder().setActor("writer");
        assertDoesNotThrow(()->ScopedTopicReports.validate(plan,owner.clone().addScopedTopicReceipts(receipt).build()));
        assertThrows(RuntimeException.class,()->ScopedTopicReports.validate(plan,owner.clone().build()));
        assertThrows(RuntimeException.class,()->ScopedTopicReports.validate(plan,owner.clone().addScopedTopicReceipts(receipt).addScopedTopicReceipts(receipt).build()));
        assertThrows(RuntimeException.class,()->ScopedTopicReports.validate(plan,owner.clone().addScopedTopicReceipts(receipt.toBuilder().clearMetadata()).build()));
        assertThrows(RuntimeException.class,()->ScopedTopicReports.validate(plan,owner.clone().addScopedTopicReceipts(receipt.toBuilder().addMetadata(verdicts.get(0))).build()));
        assertThrows(RuntimeException.class,()->ScopedTopicReports.validate(plan,owner.clone().addScopedTopicReceipts(receipt.toBuilder().setProduce(0,RemoteProto.ScopedTopicVerdict.newBuilder().setTopic("allowed"))).build()));
        assertThrows(RuntimeException.class,()->ScopedTopicReports.validate(plan,owner.clone().setActor("other").addScopedTopicReceipts(receipt).build()));
    }
}
