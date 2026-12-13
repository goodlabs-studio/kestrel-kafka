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
    private static final List<Catalogue.ExpectedRecord> EXPECTED = List.of(new Catalogue.ExpectedRecord(0, 0, null, "a"));

    @Test void aReadbackLosesItsExpectedRecordsAndKeepsItsIsolation() {
        var readback = new ActorWorkload.Readback(ReadIsolation.READ_COMMITTED, EXPECTED);
        var inputs = (ActorWorkload.Readback) ActionInputs.of(readback);
        assertEquals(ReadIsolation.READ_COMMITTED, inputs.isolation());
        assertTrue(inputs.records().isEmpty(), "the performer is not told what the engine expects to read");
        assertEquals(EXPECTED, readback.records(), "the engine keeps its original action, expectation included");
    }

    @Test void anActionWithNoExpectationIsHandedOverUnchanged() {
        var produce = new ActorWorkload.Produce("writer", List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(0), "v")));
        assertEquals(produce, ActionInputs.of(produce));
        var open = new ActorWorkload.Open("writer");
        assertEquals(open, ActionInputs.of(open));
    }

    @Test void anExactMetadataRequestLosesWhatItExpectsOfTheAnswerAndKeepsWhatItAsks() {
        var expected = new ActorWorkload.WireMetadata("probe", "t", 12, 3, List.of(new ActorWorkload.MetadataPartition(0, 0, java.util.OptionalInt.of(1), List.of(1), List.of())),
                List.of(2), 20000, false, true);
        assertTrue(ActionInputs.projectable(expected));
        var inputs = (ActorWorkload.WireMetadata) ActionInputs.of(expected);
        assertEquals(new ActorWorkload.WireMetadata("probe", "t", 12, 0, List.of(), List.of(), 20000, false, true), inputs);
        assertEquals(3, expected.expectedTopicError(), "the engine keeps its original action, expectation included");
        assertFalse(expected.partitions().isEmpty());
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

    @Test void aPlanStillStatesTheReadbackItExpects() {
        var empty = new ActorWorkload.Readback(ReadIsolation.READ_UNCOMMITTED, List.of());
        var actors = List.of(ActorWorkload.Actor.idempotentProducer("writer"));
        assertThrows(IllegalArgumentException.class, () -> PlanBuilder.legacy("t", actors,
                List.of(new ActorWorkload.Open("writer"), empty, new ActorWorkload.Close("writer")), List.of()));
    }
}
