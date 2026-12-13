// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.host.internal;

import studio.goodlabs.kafka.kestrel.definition.internal.StateQueryCodec;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
class ShareCoordinatorReportsTest {
    @Test void exactShareReceiptAndQueryRoundTrip(){
        var key=RemoteProto.ShareCoordinatorKey.newBuilder().setGroup("g").setTopic("t").setPartition(0).build();var topology=RemoteProto.StateQuery.newBuilder().setTopology(RemoteProto.TopologyQuery.newBuilder().addShareKeys(key)).build();
        assertEquals(topology,StateQueryCodec.queryToWire(RemoteWitnesses.query(topology)));
        assertThrows(RuntimeException.class,()->RemoteWitnesses.query(topology.toBuilder().setTopology(topology.getTopology().toBuilder().addShareKeys(key)).build()));
        var plan=RemoteProto.ActorWorkload.newBuilder().addActions(RemoteProto.ActorAction.newBuilder().setId("#1").setShareCoordinatorLookup(RemoteProto.ActorShareCoordinatorLookup.newBuilder().setActor("probe").setKey(key).setTimeoutMillis(1000))).build();
        var share=RemoteProto.CoordinatorKeyObservation.newBuilder().setKey("g:AQAAAAAAAAAAAAAAAAAAAA:0").setErrorCode(0).setNode(1).setEndpoint("one:9092");var group=RemoteProto.CoordinatorKeyObservation.newBuilder().setKey("g").setErrorCode(0).setNode(0).setEndpoint("zero:9092");
        var r=RemoteProto.ActorShareCoordinatorReceipt.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).setKey(key).setTopicId("01000000000000000000000000000000").setShare(share).setGroup(group).build();var owner=RemoteProto.ActorObservation.newBuilder().setActor("probe");
        assertDoesNotThrow(()->ShareCoordinatorReports.validate(plan,owner.clone().addShareCoordinatorReceipts(r).build()));
        assertThrows(RuntimeException.class,()->ShareCoordinatorReports.validate(plan,owner.clone().addShareCoordinatorReceipts(r.toBuilder().setShare(share.setKey("g"))).build()));
        assertThrows(RuntimeException.class,()->ShareCoordinatorReports.validate(plan,owner.clone().addShareCoordinatorReceipts(r.toBuilder().setGroup(group.setNode(1))).build()));
        assertThrows(RuntimeException.class,()->ShareCoordinatorReports.validate(plan,owner.clone().build()));
    }
}
