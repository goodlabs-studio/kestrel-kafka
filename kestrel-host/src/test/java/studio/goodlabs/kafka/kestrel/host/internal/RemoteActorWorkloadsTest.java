// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.host.internal;

import org.junit.jupiter.api.Test;
import java.util.Map;
import static org.junit.jupiter.api.Assertions.*;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

class RemoteActorWorkloadsTest {
    @Test void actorCatalogueDefinitionsRoundTripAndValidate() {
        for(var entry:Catalogue.list()) if(entry.actorWorkload().isPresent()) {
            var definition=RemoteCatalogue.definition(entry);
            assertEquals(entry.actorWorkload().orElseThrow(),RemoteActorWorkloads.decode(definition.getActorWorkload()));
            assertDoesNotThrow(()->RemoteScenarios.toPlan(definition,true));
        }
    }
    @Test void changedClientObservationObligationChangesDefinitionDigest() {
        var definition=RemoteCatalogue.definition(Catalogue.instantiate("produce.held-head-pipeline","1",Map.of()));
        var actor=definition.getActorWorkload().toBuilder();
        for(int i=0;i<actor.getActionsCount();i++) if(actor.getActions(i).hasNoAcks()) {
            actor.getActionsBuilder(i).getNoAcksBuilder().setTimeoutMillis(3000);
        }
        assertNotEquals(Fingerprint.ofDefinition(definition),Fingerprint.ofDefinition(definition.toBuilder().setActorWorkload(actor).build()));
    }
    @Test void transactionalEndIntentMustBeExplicitAndDigestBound() {
        var definition=RemoteCatalogue.definition(Catalogue.instantiate("transaction.end-abort-response-loss","1",Map.of()));
        var actor=definition.getActorWorkload().toBuilder();
        for(int i=0;i<actor.getActionsCount();i++) if(actor.getActions(i).hasEndTransaction()) {
            actor.getActionsBuilder(i).getEndTransactionBuilder().setCommit(true);
            assertNotEquals(Fingerprint.ofDefinition(definition),Fingerprint.ofDefinition(definition.toBuilder().setActorWorkload(actor).build()));
            actor.getActionsBuilder(i).getEndTransactionBuilder().clearCommit();
            assertThrows(IllegalArgumentException.class,()->RemoteActorWorkloads.decode(actor.build()));
            return;
        }
        fail("missing transaction end action");
    }
    @Test void countedFaultLifetimeSurvivesCatalogueEncoding() {
        var definition=RemoteCatalogue.definition(Catalogue.instantiate("transaction.concurrent-transactions-retry","1",Map.of()));
        int armed=0;
        for(var step:definition.getStepsList()) if(step.hasArm()) {
            armed++;
            var selector=step.getArm().getRule().getSelector();
            assertTrue(selector.hasOccurrenceTimes(),"a counted rule must carry its lifetime");
            assertEquals(3,selector.getOccurrenceTimes());
        }
        assertEquals(1,armed);
    }
    @Test void unknownActionAndWrongCheckpointFailClosed() {
        var definition=RemoteCatalogue.definition(Catalogue.instantiate("produce.held-head-pipeline","1",Map.of()));
        assertThrows(IllegalArgumentException.class,()->RemoteActorWorkloads.decode(definition.getActorWorkload().toBuilder().addActions(RemoteProto.ActorAction.getDefaultInstance()).build()));
        var actor=definition.getActorWorkload().toBuilder();
        for(int i=0;i<actor.getActionsCount();i++) if(actor.getActions(i).hasCheckpoint()) {actor.getActionsBuilder(i).getCheckpointBuilder().setName("different");break;}
        assertThrows(RuntimeException.class,()->RemoteScenarios.toPlan(definition.toBuilder().setActorWorkload(actor).build(),true));
    }
}
