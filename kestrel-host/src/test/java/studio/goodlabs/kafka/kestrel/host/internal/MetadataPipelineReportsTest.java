// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
class MetadataPipelineReportsTest {
    @Test void requireExactOrderedReceipts(){
        var plan=RemoteProto.ActorWorkload.newBuilder();
        for(var mode:java.util.List.of(RemoteProto.MetadataPipelineMode.METADATA_PIPELINE_MODE_SEND,RemoteProto.MetadataPipelineMode.METADATA_PIPELINE_MODE_QUIET,RemoteProto.MetadataPipelineMode.METADATA_PIPELINE_MODE_DRAIN))plan.addActions(RemoteProto.ActorAction.newBuilder().setId("#" + (plan.getActionsCount() + 1)).setMetadataPipeline(RemoteProto.ActorMetadataPipeline.newBuilder().setActor("wire").setMode(mode).addTopics("a").addTopics("b").setTimeoutMillis(1000)));
        var send=RemoteProto.ActorMetadataPipelineObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).addSentCorrelations(3).addSentCorrelations(4).build();
        var quiet=RemoteProto.ActorMetadataPipelineObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#2")).setQuiet(true).build();
        var drain=RemoteProto.ActorMetadataPipelineObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#3")).addResponses(RemoteProto.PipelineResponse.newBuilder().setCorrelation(3).setTopic("a")).addResponses(RemoteProto.PipelineResponse.newBuilder().setCorrelation(4).setTopic("b")).build();
        var obs=RemoteProto.ActorObservation.newBuilder().setActor("wire").addMetadataPipelines(send).addMetadataPipelines(quiet).addMetadataPipelines(drain).build();
        assertDoesNotThrow(()->ProtocolExchangeReports.validate(plan.build(),obs));
        assertThrows(RuntimeException.class,()->ProtocolExchangeReports.validate(plan.build(),obs.toBuilder().clearMetadataPipelines().addMetadataPipelines(send).build()));
        assertThrows(RuntimeException.class,()->ProtocolExchangeReports.validate(plan.build(),obs.toBuilder().addMetadataPipelines(send).build()));
        // what the observation must show is the definition's statement (S21), so an honest observation of another outcome is admitted
        assertDoesNotThrow(()->ProtocolExchangeReports.validate(plan.build(),obs.toBuilder().setMetadataPipelines(1,quiet.toBuilder().setQuiet(false)).build()));
        assertThrows(RuntimeException.class,()->ProtocolExchangeReports.validate(plan.build(),obs.toBuilder().setMetadataPipelines(2,drain.toBuilder().setResponses(0,drain.getResponses(1))).build()));
        assertThrows(RuntimeException.class,()->ProtocolExchangeReports.validate(plan.build(),obs.toBuilder().setMetadataPipelines(2,drain.toBuilder().setResponses(0,drain.getResponses(0).toBuilder().setTopic("b"))).build()));
    }
}
