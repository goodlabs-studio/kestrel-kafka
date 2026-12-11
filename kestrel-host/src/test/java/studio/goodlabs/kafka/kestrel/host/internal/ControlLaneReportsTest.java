// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.host.internal;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
import studio.goodlabs.kafka.kestrel.domain.assertion.ControlLaneReport;

class ControlLaneReportsTest {
    @Test void actualZeroIsNotAnAbsentCallbackField(){
        var callback=RemoteProto.ActorControlAck.newBuilder().setPartition(0).setOffset(0).setValue("");
        var observation=RemoteProto.ActorQueuedCallbacks.newBuilder().setActor("writer").addCallbacks(callback);
        var receipt=RemoteProto.ActorControlReceipt.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setOrdinal(2)).setAcknowledged(observation);
        var report=RemoteProto.ActorCompletionReport.newBuilder().addControlReceipts(receipt);
        var result=ControlLaneReports.domain(report.build()).orElseThrow();
        assertEquals(new ControlLaneReport.Ack(0,0,"",""),((ControlLaneReport.Acknowledged)result.receipts().get(0)).callbacks().get(0));
        for(var malformed:java.util.List.of(callback.clone().clearPartition(),callback.clone().clearOffset(),callback.clone().clearValue())){
            var bad=report.clone().setControlReceipts(0,receipt.clone().setAcknowledged(observation.clone().setCallbacks(0,malformed))).build();
            assertThrows(IllegalArgumentException.class,()->ControlLaneReports.domain(bad));
        }
    }
    @Test void quietReceiptRequiresActualDurationAndCount(){
        var quiet=RemoteProto.ActorQuietCallbacks.newBuilder().setActor("writer").setElapsedNanos(100_000_000).setCompletions(0);
        var receipt=RemoteProto.ActorControlReceipt.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setOrdinal(2)).setQuiet(quiet);
        var report=RemoteProto.ActorCompletionReport.newBuilder().addControlReceipts(receipt);
        assertDoesNotThrow(()->ControlLaneReports.domain(report.build()));
        assertThrows(IllegalArgumentException.class,()->ControlLaneReports.domain(report.clone().setControlReceipts(0,receipt.clone().setQuiet(quiet.clone().clearCompletions())).build()));
        assertThrows(IllegalArgumentException.class,()->ControlLaneReports.domain(report.clone().setControlReceipts(0,receipt.clone().setQuiet(quiet.clone().clearElapsedNanos())).build()));
    }
}
