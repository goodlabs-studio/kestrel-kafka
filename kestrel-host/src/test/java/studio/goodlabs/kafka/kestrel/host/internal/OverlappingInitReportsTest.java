// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.host.internal;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
class OverlappingInitReportsTest {
    @Test void requiresOrderedConditionalReceipts(){
        var plan=RemoteProto.ActorWorkload.newBuilder().addActions(RemoteProto.ActorAction.newBuilder().setId("#1").setStartTransactionInit(RemoteProto.ActorStartTransactionInit.newBuilder().setActor("old").setTimeoutMillis(1000))).addActions(RemoteProto.ActorAction.newBuilder().setId("#2").setAwaitTransactionInit(RemoteProto.ActorAwaitTransactionInit.newBuilder().setActor("old").setStart(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")))).addActions(RemoteProto.ActorAction.newBuilder().setId("#3").setProbeSupersededTransaction(RemoteProto.ActorProbeSupersededTransaction.newBuilder().setActor("old").setPeerActor("new").setValue("stale").setTimeoutMillis(1000))).build();
        var success=RemoteProto.ActorTransactionInitReceipt.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#2")).setStart(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#1")).setErrorCode(0).setProducerId(9).setEpoch(1).build();
        var refusal=success.toBuilder().setErrorCode(47).clearProducerId().clearEpoch().build();
        var rejected=RemoteProto.ActorSupersededTransactionReceipt.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#3")).addCodes(47).addCodes(47).addCodes(47).build();
        var skipped=rejected.toBuilder().clearCodes().build();
        var b=RemoteProto.ActorObservation.newBuilder().setActor("old");
        assertDoesNotThrow(()->OverlappingInitReports.validate(plan,b.clone().addTransactionInitReceipts(success).addSupersededTransactionReceipts(rejected).build()));
        assertDoesNotThrow(()->OverlappingInitReports.validate(plan,b.clone().addTransactionInitReceipts(refusal).addSupersededTransactionReceipts(skipped).build()));
        assertThrows(RuntimeException.class,()->OverlappingInitReports.validate(plan,b.clone().addTransactionInitReceipts(success).addSupersededTransactionReceipts(skipped).build()));
        assertThrows(RuntimeException.class,()->OverlappingInitReports.validate(plan,b.clone().addTransactionInitReceipts(refusal).addSupersededTransactionReceipts(rejected).build()));
        assertThrows(RuntimeException.class,()->OverlappingInitReports.validate(plan,b.clone().addTransactionInitReceipts(success.toBuilder().clearEpoch()).addSupersededTransactionReceipts(rejected).build()));
        assertThrows(RuntimeException.class,()->OverlappingInitReports.validate(plan,b.clone().addTransactionInitReceipts(success.toBuilder().setStart(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#2"))).addSupersededTransactionReceipts(rejected).build()));
        assertThrows(RuntimeException.class,()->OverlappingInitReports.validate(plan,b.clone().addTransactionInitReceipts(success).build()));
    }
}
