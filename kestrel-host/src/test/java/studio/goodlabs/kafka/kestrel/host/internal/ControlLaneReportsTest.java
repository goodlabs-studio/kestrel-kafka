// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.host.internal;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

class ControlLaneReportsTest {
    @Test void quietReceiptRequiresActualDurationAndCount(){
        var quiet=RemoteProto.ActorQuietCallbacks.newBuilder().setActor("writer").setElapsedNanos(100_000_000).setCompletions(0);
        var receipt=RemoteProto.ActorControlReceipt.newBuilder().setAction(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.ActionRef.newBuilder().setId("#2")).setQuiet(quiet);
        var report=RemoteProto.ActorCompletionReport.newBuilder().addControlReceipts(receipt);
        assertDoesNotThrow(()->ControlLaneReports.domain(report.build()));
        assertThrows(IllegalArgumentException.class,()->ControlLaneReports.domain(report.clone().setControlReceipts(0,receipt.clone().setQuiet(quiet.clone().clearCompletions())).build()));
        assertThrows(IllegalArgumentException.class,()->ControlLaneReports.domain(report.clone().setControlReceipts(0,receipt.clone().setQuiet(quiet.clone().clearElapsedNanos())).build()));
    }
}
