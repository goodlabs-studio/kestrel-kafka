// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Action;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;

/** What a consumer-supplied binding is handed carries no expectation (C3), and the engine's own action keeps it. */
class ActionInputsTest {
    @Test void aReadbackAsksForAnExtentAndHoldsNoRecordItExpects() {
        var readback = new ActorWorkload.Readback(ReadIsolation.READ_COMMITTED, List.of(new ActorWorkload.ReadExtent(0, 3)));
        var inputs = (ActorWorkload.Readback) ActionInputs.of(readback);
        assertEquals(readback, inputs, "a read is handed over as it is: it holds no expectation to clear");
        assertEquals(ReadIsolation.READ_COMMITTED, inputs.isolation());
        assertEquals(List.of(new ActorWorkload.ReadExtent(0, 3)), inputs.extent(), "the performer is told how much to read, never what the records must be");
    }

    @Test void anActionWithNoExpectationIsHandedOverUnchanged() {
        var produce = new ActorWorkload.Produce("writer", List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(0), "v")));
        assertEquals(produce, ActionInputs.of(produce));
        var open = new ActorWorkload.Open("writer");
        assertEquals(open, ActionInputs.of(open));
    }

    @Test void anExactMetadataRequestHoldsNothingItExpectsSoItIsHandedOverUnchanged() {
        var request = new ActorWorkload.WireMetadata("probe","t",12,20000,false,true);
        assertTrue(ActionInputs.projectable(request));
        assertEquals(request, ActionInputs.of(request));
    }

    @Test void aSeededRecordHasNoExpectationAndIsHandedOverUnchanged() {
        var seed = new ActorWorkload.SeedRecord("t", 1, "v", 5000);
        assertTrue(ActionInputs.projectable(seed));
        assertEquals(seed, ActionInputs.of(seed));
    }

    @Test void anActionThatEmbedsAnExpectationHasNoInputsOnlyFormAndIsNeverHandedOverIntact() {
        Action wire = new ActorWorkload.PollRecords("reader", java.util.List.of(new ActorWorkload.OffsetValue(0, 0, "v")), 0, 1000);
        assertFalse(ActionInputs.projectable(wire));
        assertThrows(IllegalArgumentException.class, () -> ActionInputs.of(wire));
        assertFalse(ActionInputs.projectable(new ActorWorkload.Checkpoint("c")), "a checkpoint is the engine's, never handed to a performer");
    }

    @Test void aReadThatAsksForNothingIsRefused() {
        // the request says how much to read; a read of no partition (or of one partition twice) is no request
        assertThrows(IllegalArgumentException.class, () -> new ActorWorkload.Readback(ReadIsolation.READ_UNCOMMITTED, List.of()));
        assertThrows(IllegalArgumentException.class, () -> new ActorWorkload.Readback(ReadIsolation.READ_UNCOMMITTED, List.of(new ActorWorkload.ReadExtent(0, 1), new ActorWorkload.ReadExtent(0, 2))));
        assertThrows(IllegalArgumentException.class, () -> new ActorWorkload.ReadExtent(0, 0));
    }
}
