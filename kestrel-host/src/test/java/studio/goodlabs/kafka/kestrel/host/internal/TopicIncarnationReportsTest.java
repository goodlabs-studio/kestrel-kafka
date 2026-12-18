// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.host.internal;

import studio.goodlabs.kafka.kestrel.definition.internal.DefinitionEncoder;
import studio.goodlabs.kafka.kestrel.definition.internal.ActorWorkloadCodec;

import java.util.*;
import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;

class TopicIncarnationReportsTest {
    @Test void retiredIdentityComesFromActualPrecedingMetadata(){
        byte[] old=new byte[16];old[15]=1;byte[] fresh=new byte[16];fresh[15]=2;
        var plan=RemoteProto.ActorWorkload.newBuilder().setTopic("orders")
            .addActions(RemoteProto.ActorAction.newBuilder().setId("#1").setWireMetadata(RemoteProto.ActorWireMetadata.newBuilder().setActor("old").setTopic("orders").setVersion(12).setTimeoutMillis(1000)))
            .addActions(RemoteProto.ActorAction.newBuilder().setId("#2").setWireMetadata(RemoteProto.ActorWireMetadata.newBuilder().setActor("fresh").setTopic("orders").setVersion(12).setTimeoutMillis(1000)))
            .addActions(RemoteProto.ActorAction.newBuilder().setId("#3").setWirePartitionRead(RemoteProto.ActorWirePartitionRead.newBuilder().setActor("fresh").setPartition(0).setVersion(13).setCurrentEpoch(-1).setOperation(RemoteProto.PartitionReadOperation.PARTITION_READ_OPERATION_FETCH).setTimeoutMillis(1000).setMetadata(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")))).build();
        var metadata=RemoteProto.ActorWireMetadataObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).setTopic("orders").setTopicError(0).setTopicId(HexFormat.of().formatHex(old));
        var receipt=RemoteProto.ActorWireFetchObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#3")).setTopicId(ByteString.copyFrom(old)).setPartition(0).setErrorCode(100).setHighWatermark(-1).setRecordBytes(0).build();
        var owner=RemoteProto.ActorObservation.newBuilder().setActor("fresh").addWireFetches(receipt).build();
        var report=RemoteProto.ActorCompletionReport.newBuilder().addActors(RemoteProto.ActorObservation.newBuilder().setActor("old").addWireMetadata(metadata)).addActors(owner).build();
        assertDoesNotThrow(()->TopicIncarnationReports.validate(plan,report));
        assertThrows(RuntimeException.class,()->TopicIncarnationReports.validate(plan,report.toBuilder().setActors(1,owner.toBuilder().setWireFetches(0,receipt.toBuilder().setTopicId(ByteString.copyFrom(fresh)))).build()));
        assertThrows(RuntimeException.class,()->TopicIncarnationReports.validate(plan,report.toBuilder().setActors(1,owner.toBuilder().setWireFetches(0,receipt.toBuilder().clearHighWatermark())).build()));
        assertThrows(RuntimeException.class,()->TopicIncarnationReports.validate(plan,report.toBuilder().setActors(1,owner.toBuilder().setWireFetches(0,receipt.toBuilder().clearRecordBytes())).build()));
        assertThrows(RuntimeException.class,()->TopicIncarnationReports.validate(plan,report.toBuilder().removeActors(0).build()));
        // the value of every record the answer held (S24c): they are reported with the watermark and the size, never alone, never for records of no size, never truncated
        java.util.function.Function<RemoteProto.ActorWireFetchObservation.Builder,RemoteProto.ActorCompletionReport> with=r->report.toBuilder().setActors(1,owner.toBuilder().setWireFetches(0,r)).build();
        assertDoesNotThrow(()->TopicIncarnationReports.validate(plan,with.apply(receipt.toBuilder().setErrorCode(0).setHighWatermark(2).setRecordBytes(80).addRecordValues("old0").addRecordValues("old1"))));
        assertThrows(RuntimeException.class,()->TopicIncarnationReports.validate(plan,with.apply(receipt.toBuilder().clearHighWatermark().clearRecordBytes().addRecordValues("old0"))));
        assertThrows(RuntimeException.class,()->TopicIncarnationReports.validate(plan,with.apply(receipt.toBuilder().setErrorCode(0).setHighWatermark(2).setRecordBytes(0).addRecordValues("old0"))));
        assertThrows(RuntimeException.class,()->TopicIncarnationReports.validate(plan,with.apply(receipt.toBuilder().setErrorCode(0).setHighWatermark(1).setRecordBytes(400).addRecordValues("x".repeat(257)))));
        var many=receipt.toBuilder().setErrorCode(0).setHighWatermark(257).setRecordBytes(4000);
        for(int i=0;i<257;i++)many.addRecordValues("v");
        assertThrows(RuntimeException.class,()->TopicIncarnationReports.validate(plan,with.apply(many)));
    }
    @Test void definitionRoundTripsAndFingerprintBindsExtentAndIdentity(){
        var entry=Catalogue.instantiate("metadata.topic-incarnation","5",Map.of());var d=DefinitionEncoder.definition(entry);
        assertEquals(entry.actorWorkload().orElseThrow(),ActorWorkloadCodec.decode(d.getWorkload().getActorPlan()));
        assertDoesNotThrow(()->RemoteScenarios.toPlan(d,true));
        var changed=d.toBuilder();boolean found=false;
        for(var a:changed.getWorkloadBuilder().getActorPlanBuilder().getActionsBuilderList())if(a.hasWirePartitionRead() && a.getWirePartitionRead().getVersion()==13){a.getWirePartitionReadBuilder().setFetchOffset(7);found=true;break;}
        assertTrue(found);assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(changed.build()));
        changed=d.toBuilder();found=false;
        for(var a:changed.getAssertionsBuilderList())if(a.hasTopicIdFetch()){a.getTopicIdFetchBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#99"));found=true;break;}
        assertTrue(found);assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(changed.build()));
        final var invalid=changed.build();assertThrows(RuntimeException.class,()->RemoteScenarios.toPlan(invalid,true));
    }
}
