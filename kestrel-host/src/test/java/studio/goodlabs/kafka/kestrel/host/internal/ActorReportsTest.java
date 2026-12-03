// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.host.internal;

import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
import static org.junit.jupiter.api.Assertions.*;
import static studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.*;

class ActorReportsTest {
    private static ActorWorkload workload() {
        return ActorWorkload.newBuilder().setTopic("orders").addActors(WorkloadActor.newBuilder().setId("wire").setRole(WorkloadActorRole.WORKLOAD_ACTOR_ROLE_WIRE))
                .addActions(ActorAction.newBuilder().setWireInitProducerId(ActorWireInitProducerId.newBuilder().setActor("wire").setVersion(5).setTimeoutMillis(1000))).build();
    }
    @Test void completenessAndExactVersionAreRequired() {
        var identity=ActorProducerIdentity.newBuilder().setProducerId(12).setVersion(5);
        var observation=ActorObservation.newBuilder().setActor("wire").addProducerIdentities(identity);
        var report=ActorCompletionReport.newBuilder().addCompletedActions(1).addActors(observation).build();
        assertDoesNotThrow(()->ActorReports.report(workload(),report));
        assertThrows(RuntimeException.class,()->ActorReports.report(workload(),report.toBuilder().clearCompletedActions().build()));
        assertThrows(RuntimeException.class,()->ActorReports.report(workload(),report.toBuilder().addActors(observation).build()));
        assertThrows(RuntimeException.class,()->ActorReports.report(workload(),report.toBuilder().setActors(0,observation.clearProducerIdentities()).build()));
        assertThrows(RuntimeException.class,()->ActorReports.report(workload(),report.toBuilder().setActors(0,observation.addProducerIdentities(identity.setVersion(4))).build()));
    }
    @Test void anAcknowledgementWithoutAnOffsetIsCompletionButNotBelowUnknown() {
        // A relayed DUPLICATE_SEQUENCE_NUMBER completes the batch with Kafka's unknown offset -1; anything lower is malformed.
        var produce=ActorAction.newBuilder().setProduce(ActorProduce.newBuilder().setActor("wire")).build();
        var w=workload().toBuilder().clearActions().addActions(produce).build();
        var ack=ActorAckObservation.newBuilder().setPartition(0).setValue("v");
        var base=ActorCompletionReport.newBuilder().addCompletedActions(1);
        assertDoesNotThrow(()->ActorReports.report(w,base.clone().addActors(ActorObservation.newBuilder().setActor("wire").addAcknowledgements(ack.clone().setOffset(-1))).build()));
        assertThrows(RuntimeException.class,()->ActorReports.report(w,base.clone().addActors(ActorObservation.newBuilder().setActor("wire").addAcknowledgements(ack.clone().setOffset(-2))).build()));
    }
    @Test void interventionReceiptCannotSubstituteAnotherAction() {
        var intervention=InterventionBinding.newBuilder().setCheckpoint("outage").setMode(InterventionMode.INTERVENTION_MODE_EXTERNAL).setActionId("restart").build();
        var binding=ActorBinding.newBuilder().setClientProfile("native").addInterventions(intervention).build();
        var receipt=InterventionReceipt.newBuilder().setBinding(intervention).build();
        assertDoesNotThrow(()->ActorReports.receipt(binding,"outage",receipt));
        assertThrows(RuntimeException.class,()->ActorReports.receipt(binding,"outage",null));
        assertThrows(RuntimeException.class,()->ActorReports.receipt(binding,"other",receipt));
        assertThrows(RuntimeException.class,()->ActorReports.receipt(binding,"outage",receipt.toBuilder().setBinding(intervention.toBuilder().setActionId("different")).build()));
    }
    @Test void everyNativeAdminVerdictMustMatchItsResourceAndAction() {
        var admin=ActorTopicAdmin.newBuilder().setActor("wire").setOperation(TopicAdminKind.TOPIC_ADMIN_KIND_DELETE)
                .addResources(ActorTopicAdminResource.newBuilder().setTopic("existing").setExpectedError(0))
                .addResources(ActorTopicAdminResource.newBuilder().setTopic("missing").setExpectedError(3));
        var w=workload().toBuilder().clearActions().addActions(ActorAction.newBuilder().setTopicAdmin(admin)).build();
        var results=ActorTopicAdminObservation.newBuilder().setActionOrdinal(1)
                .addVerdicts(ActorTopicVerdict.newBuilder().setTopic("existing").setErrorCode(0))
                .addVerdicts(ActorTopicVerdict.newBuilder().setTopic("missing").setErrorCode(3));
        var observation=ActorObservation.newBuilder().setActor("wire").addTopicAdminObservations(results);
        var report=ActorCompletionReport.newBuilder().addCompletedActions(1).addActors(observation).build();
        assertDoesNotThrow(()->ActorReports.report(w,report));
        assertThrows(RuntimeException.class,()->ActorReports.report(w,report.toBuilder().setActors(0,observation.clone().clearTopicAdminObservations()).build()));
        assertThrows(RuntimeException.class,()->ActorReports.report(w,report.toBuilder().setActors(0,observation.clone().setTopicAdminObservations(0,results.clone().setActionOrdinal(2))).build()));
        assertThrows(RuntimeException.class,()->ActorReports.report(w,report.toBuilder().setActors(0,observation.clone().setTopicAdminObservations(0,results.clone().setVerdicts(1,ActorTopicVerdict.newBuilder().setTopic("missing").setErrorCode(0)))).build()));
    }
}
