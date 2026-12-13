// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.host.internal;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
class ControllerReportsTest {
    @Test void receiptsMustMatchEveryActionAndCannotSubstituteRoutes(){
        var p=RemoteProto.ActorWorkload.newBuilder().addActions(RemoteProto.ActorAction.newBuilder().setId("#1").setControllerExchange(RemoteProto.ActorControllerExchange.newBuilder().setActor("a").setCreate(true).setBroker(1).setTopicPrefix("t").setAttempts(2).setRefresh(true))).build();
        var r=RemoteProto.ActorControllerObservation.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).setBroker(1).setCreatedTopic("t-2").setAttempts(2).build();
        var a=RemoteProto.ActorObservation.newBuilder().setActor("a").addControllerExchanges(r).build();
        assertDoesNotThrow(()->ControllerReports.validate(p,a));
        assertThrows(RuntimeException.class,()->ControllerReports.validate(p,a.toBuilder().clearControllerExchanges().build()));
        assertThrows(RuntimeException.class,()->ControllerReports.validate(p,a.toBuilder().addControllerExchanges(r).build()));
        assertThrows(RuntimeException.class,()->ControllerReports.validate(p,a.toBuilder().setControllerExchanges(0,r.toBuilder().clearBroker()).build()));
        assertThrows(RuntimeException.class,()->ControllerReports.validate(p,a.toBuilder().setControllerExchanges(0,r.toBuilder().setBroker(0)).build()));
        assertThrows(RuntimeException.class,()->ControllerReports.validate(p,a.toBuilder().setControllerExchanges(0,r.toBuilder().setCreatedTopic("t-1")).build()));
        assertThrows(RuntimeException.class,()->ControllerReports.validate(p,a.toBuilder().setControllerExchanges(0,r.toBuilder().setAttempts(3)).build()));
        assertThrows(RuntimeException.class,()->ControllerReports.validate(p,a.toBuilder().setControllerExchanges(0,r.toBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#2"))).build()));
    }
}
