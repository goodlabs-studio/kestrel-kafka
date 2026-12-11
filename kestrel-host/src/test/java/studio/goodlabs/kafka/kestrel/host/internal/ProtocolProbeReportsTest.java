// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.host.internal;

import studio.goodlabs.kafka.kestrel.definition.internal.DefinitionEncoder;
import studio.goodlabs.kafka.kestrel.definition.internal.ActorWorkloadCodec;
import org.junit.jupiter.api.Test;
import java.util.Map;
import com.google.protobuf.ByteString;
import static org.junit.jupiter.api.Assertions.*;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
class ProtocolProbeReportsTest {
    @Test void exactPairDefinitionRoundTripsAndFingerprintsTag(){
        var entry=studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue.instantiate("protocol.unknown-tag-equivalence","1",Map.of());
        var d=DefinitionEncoder.definition(entry);
        assertEquals(entry.actorWorkload().orElseThrow(),ActorWorkloadCodec.decode(d.getWorkload().getActorPlan()));
        assertDoesNotThrow(()->RemoteScenarios.toPlan(d,true));
        var changed=d.toBuilder();changed.getWorkloadBuilder().getActorPlanBuilder().getActionsBuilder(1).getProtocolProbePairBuilder().getTagBuilder().setId(65001);
        assertNotEquals(Fingerprint.ofDefinition(d),Fingerprint.ofDefinition(changed.build()));
        assertThrows(RuntimeException.class,()->RemoteScenarios.toPlan(changed.build(),true));
    }
    @Test void exactReceiptsCannotBeOmittedDuplicatedOrSubstituted(){
        var a=RemoteProto.ActorProtocolProbePair.newBuilder().setActor("probe").setApi(0).setVersion(9).setRoute(RemoteProto.ProbeRoute.PROBE_ROUTE_LEADER).setPlainTopic("plain").setTaggedTopic("tagged").setTag(RemoteProto.ProtocolBodyTag.newBuilder().setId(65000).setPayload(ByteString.copyFrom(new byte[]{0,-1,3}))).setTimeoutMillis(20000).build();
        var plan=RemoteProto.ActorWorkload.newBuilder().addActions(RemoteProto.ActorAction.newBuilder().setProtocolProbePair(a)).build();
        var p=RemoteProto.ProtocolProbeLeg.newBuilder().setApi(0).setVersion(9).setTopic("plain").setTopicId("1".repeat(32)).setProducerId(1).setProducerEpoch(0).setBroker(0).setEndpoint("localhost:9000").setRequestDigest("a".repeat(64)).addCommitCodes(0).addEnrolCodes(0).addResponseCodes(0).build();
        var t=p.toBuilder().setTopic("tagged").setTopicId("2".repeat(32)).setProducerId(2).setTag(RemoteProto.ProtocolBodyTag.newBuilder().setId(65000).setPayload(ByteString.copyFrom(new byte[]{0,-1,3}))).setRequestDigest("b".repeat(64)).build();
        var r=RemoteProto.ActorProtocolProbeReceipt.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setOrdinal(1)).setPlain(p).setTagged(t).build();var owner=RemoteProto.ActorObservation.newBuilder().setActor("probe");
        assertDoesNotThrow(()->ProtocolProbeReports.validate(plan,owner.clone().addProtocolProbeReceipts(r).build()));
        assertThrows(RuntimeException.class,()->ProtocolProbeReports.validate(plan,owner.clone().build()));
        assertThrows(RuntimeException.class,()->ProtocolProbeReports.validate(plan,owner.clone().addProtocolProbeReceipts(r).addProtocolProbeReceipts(r).build()));
        assertThrows(RuntimeException.class,()->ProtocolProbeReports.validate(plan,owner.clone().addProtocolProbeReceipts(r.toBuilder().setTagged(t.toBuilder().clearVersion())).build()));
        assertThrows(RuntimeException.class,()->ProtocolProbeReports.validate(plan,owner.clone().addProtocolProbeReceipts(r.toBuilder().setTagged(t.toBuilder().setTag(t.getTag().toBuilder().setId(65001)))).build()));
        assertThrows(RuntimeException.class,()->ProtocolProbeReports.validate(plan,owner.clone().setActor("other").addProtocolProbeReceipts(r).build()));
    }
    /** The full unsigned range is the remote REPRESENTATION's; the Java executor admits only the IDs its pinned client codec can carry. */
    @Test void anExecutorsObservedReceiptIsExportedCompletelyAndDecodesToItself(){
        var tag=new studio.goodlabs.kafka.kestrel.domain.kafka.UnknownBodyTag(4_000_000_000L,new byte[]{0,-1,3});
        var plain=new studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolProbeReport.Leg(0,9,"plain","1".repeat(32),11,0,2,"localhost:9002",java.util.Optional.empty(),"a".repeat(64),java.util.List.of(0),java.util.List.of(0,0),java.util.List.of(0));
        var tagged=new studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolProbeReport.Leg(0,9,"tagged","2".repeat(32),12,0,2,"localhost:9002",java.util.Optional.of(tag),"b".repeat(64),java.util.List.of(0),java.util.List.of(0,0),java.util.List.of(0));
        var receipt=new studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolProbeReport.Receipt("probe",studio.goodlabs.kafka.kestrel.domain.identity.ActionId.legacy(1),plain,tagged);
        var wire=ProtocolProbeReports.encodeReceipt(receipt,studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs.Form.LEGACY_ORDINAL);
        assertTrue(wire.getPlain().getBroker()==2 && !wire.getPlain().hasTag() && wire.getTagged().hasTag());
        assertEquals(receipt,ProtocolProbeReports.receipt("probe",wire));
        var brokerless=new studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolProbeReport.Leg(18,3,"p","1".repeat(32),11,0,-1,"localhost:9002",java.util.Optional.empty(),"a".repeat(64),java.util.List.of(0),java.util.List.of(0),java.util.List.of(0));
        assertEquals(brokerless,ProtocolProbeReports.leg(ProtocolProbeReports.encodeLeg(brokerless)));
    }
}
