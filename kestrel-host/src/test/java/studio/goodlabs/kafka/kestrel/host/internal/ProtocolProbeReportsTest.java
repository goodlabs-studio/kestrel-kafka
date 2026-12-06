// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.host.internal;
import org.junit.jupiter.api.Test;
import java.util.Map;
import com.google.protobuf.ByteString;
import static org.junit.jupiter.api.Assertions.*;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
class ProtocolProbeReportsTest {
    @Test void exactPairDefinitionRoundTripsAndFingerprintsTag(){
        var entry=studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue.instantiate("protocol.unknown-tag-equivalence","1",Map.of());
        var d=RemoteCatalogue.definition(entry);
        assertEquals(entry.actorWorkload().orElseThrow(),RemoteActorWorkloads.decode(d.getActorWorkload()));
        assertDoesNotThrow(()->RemoteScenarios.toPlan(d,true));
        var changed=d.toBuilder();changed.getActorWorkloadBuilder().getActionsBuilder(1).getProtocolProbePairBuilder().getTagBuilder().setId(65001);
        assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(changed.build()));
        assertThrows(RuntimeException.class,()->RemoteScenarios.toPlan(changed.build(),true));
    }
    @Test void exactReceiptsCannotBeOmittedDuplicatedOrSubstituted(){
        var a=RemoteProto.ActorProtocolProbePair.newBuilder().setActor("probe").setApi(0).setVersion(9).setRoute(RemoteProto.ProbeRoute.PROBE_ROUTE_LEADER).setPlainTopic("plain").setTaggedTopic("tagged").setTag(RemoteProto.ProtocolBodyTag.newBuilder().setId(65000).setPayload(ByteString.copyFrom(new byte[]{0,-1,3}))).setTimeoutMillis(20000).build();
        var plan=RemoteProto.ActorWorkload.newBuilder().addActions(RemoteProto.ActorAction.newBuilder().setProtocolProbePair(a)).build();
        var p=RemoteProto.ProtocolProbeLeg.newBuilder().setApi(0).setVersion(9).setTopic("plain").setTopicId("1".repeat(32)).setProducerId(1).setProducerEpoch(0).setBroker(0).setEndpoint("localhost:9000").setRequestDigest("a".repeat(64)).addCommitCodes(0).addEnrolCodes(0).addResponseCodes(0).build();
        var t=p.toBuilder().setTopic("tagged").setTopicId("2".repeat(32)).setProducerId(2).setTag(RemoteProto.ProtocolBodyTag.newBuilder().setId(65000).setPayload(ByteString.copyFrom(new byte[]{0,-1,3}))).setRequestDigest("b".repeat(64)).build();
        var r=RemoteProto.ActorProtocolProbeReceipt.newBuilder().setActionOrdinal(1).setPlain(p).setTagged(t).build();var owner=RemoteProto.ActorObservation.newBuilder().setActor("probe");
        assertDoesNotThrow(()->ProtocolProbeReports.validate(plan,owner.clone().addProtocolProbeReceipts(r).build()));
        assertThrows(RuntimeException.class,()->ProtocolProbeReports.validate(plan,owner.clone().build()));
        assertThrows(RuntimeException.class,()->ProtocolProbeReports.validate(plan,owner.clone().addProtocolProbeReceipts(r).addProtocolProbeReceipts(r).build()));
        assertThrows(RuntimeException.class,()->ProtocolProbeReports.validate(plan,owner.clone().addProtocolProbeReceipts(r.toBuilder().setTagged(t.toBuilder().clearVersion())).build()));
        assertThrows(RuntimeException.class,()->ProtocolProbeReports.validate(plan,owner.clone().addProtocolProbeReceipts(r.toBuilder().setTagged(t.toBuilder().setTag(t.getTag().toBuilder().setId(65001)))).build()));
        assertThrows(RuntimeException.class,()->ProtocolProbeReports.validate(plan,owner.clone().setActor("other").addProtocolProbeReceipts(r).build()));
    }
}
