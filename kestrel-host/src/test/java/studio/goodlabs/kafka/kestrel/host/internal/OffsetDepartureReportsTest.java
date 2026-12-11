// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.host.internal;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
class OffsetDepartureReportsTest {
    @Test void requiresActualJoinedDepartureAndExactFreshOffset(){
        var start=RemoteProto.ActorOffsetRequest.newBuilder().setTimeoutMillis(1000).setActor("old").setGroup("a").setMode(RemoteProto.OffsetMode.OFFSET_MODE_START_COMMIT).setOffset(7).setErrorCode(0);
        var depart=RemoteProto.ActorOffsetRequest.newBuilder().setTimeoutMillis(1000).setActor("old").setGroup("a").setMode(RemoteProto.OffsetMode.OFFSET_MODE_DEPART).setStart(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setOrdinal(1)).setErrorCode(0);
        var fetch=RemoteProto.ActorOffsetRequest.newBuilder().setTimeoutMillis(1000).setActor("fresh").setGroup("b").setMode(RemoteProto.OffsetMode.OFFSET_MODE_FETCH).setOffset(-1).setErrorCode(0);
        var plan=RemoteProto.ActorWorkload.newBuilder().addActions(RemoteProto.ActorAction.newBuilder().setOffsetRequest(start)).addActions(RemoteProto.ActorAction.newBuilder().setOffsetRequest(depart)).addActions(RemoteProto.ActorAction.newBuilder().setOffsetRequest(fetch)).build();
        var close=RemoteProto.ActorOffsetReceipt.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setOrdinal(2)).setGroup("a").setDepartedStart(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setOrdinal(1));
        var absent=RemoteProto.ActorOffsetReceipt.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setOrdinal(3)).setGroup("b").setErrorCode(69).setOffset(-1);
        assertDoesNotThrow(()->OffsetDepartureReports.validate(plan,RemoteProto.ActorObservation.newBuilder().setActor("old").addOffsetReceipts(close).build()));
        assertThrows(RuntimeException.class,()->OffsetDepartureReports.validate(plan,RemoteProto.ActorObservation.newBuilder().setActor("old").addOffsetReceipts(close.setErrorCode(0)).build()));
        assertDoesNotThrow(()->OffsetDepartureReports.validate(plan,RemoteProto.ActorObservation.newBuilder().setActor("fresh").addOffsetReceipts(absent).build()));
        assertThrows(RuntimeException.class,()->OffsetDepartureReports.validate(plan,RemoteProto.ActorObservation.newBuilder().setActor("fresh").addOffsetReceipts(absent.setOffset(7)).build()));
    }
}
