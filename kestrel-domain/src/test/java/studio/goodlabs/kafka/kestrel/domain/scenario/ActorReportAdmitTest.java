// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ControlLaneReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;

/**
 * The incremental receipt admission of a host-driven binding (#525, S7b): the same rules as the whole completion, applied to the prefix of the
 * plan as each receipt is reported, so a receipt that is missing, foreign or malformed is refused the moment it is reported and never later
 * explained away by a later one.
 */
class ActorReportAdmitTest {
    private static final ActionId OPEN = ActionId.legacy(1), SEND = ActionId.legacy(2), ACKS = ActionId.legacy(3), READ = ActionId.legacy(4),
            PRODUCE = ActionId.legacy(5), CLOSE = ActionId.legacy(6);

    private static ActorWorkload plan() {
        return PlanBuilder.legacy("t", List.of(ActorWorkload.Actor.idempotentProducer("w")), List.of(
                new ActorWorkload.Open("w"),
                new ActorWorkload.QueueProduce("w", List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(0), "a"))),
                new ActorWorkload.AwaitAcks("w", 5000),
                new ActorWorkload.Readback(ReadIsolation.READ_UNCOMMITTED, List.of(new Catalogue.ExpectedRecord(0, 0, null, "a"))),
                new ActorWorkload.Produce("w", List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(0), "b"))),
                new ActorWorkload.Close("w")));
    }

    private static ControlLaneReport acknowledged(String value, String error) {
        return new ControlLaneReport(List.of(new ControlLaneReport.Acknowledged(ACKS, "w", List.of(new ControlLaneReport.Ack(0, 0, value, error)))));
    }

    private static ActorReadReport read(ReadIsolation isolation, String... values) {
        var seen = new ArrayList<ActorReadReport.ObservedRecord>();
        for (int i = 0; i < values.length; i++) seen.add(new ActorReadReport.ObservedRecord("t", 0, i, null, values[i]));
        return new ActorReadReport(List.of(new ActorReadReport.Read(READ, ActorReadReport.Kind.READBACK, isolation, 0, seen)));
    }

    @Test void anActionWithNoReceiptFamilyIsAdmittedWithNoReceiptAndRefusedOneThatIsNotItsOwn() {
        var plan = plan();
        var earlier = List.<WorkloadObservations>of(acknowledged("a", ""), read(ReadIsolation.READ_UNCOMMITTED, "a"));
        assertDoesNotThrow(() -> ActorReportContract.admit(plan, OPEN, List.of()));
        assertDoesNotThrow(() -> ActorReportContract.admit(plan, SEND, List.of()), "queued sends are not yet an undrained scope");
        // Produce and Close are reached only after the receipts of the actions before them
        assertDoesNotThrow(() -> ActorReportContract.admit(plan, PRODUCE, earlier));
        assertDoesNotThrow(() -> ActorReportContract.admit(plan, CLOSE, earlier));
        var foreign = assertThrows(IllegalArgumentException.class, () -> ActorReportContract.admit(plan, OPEN, List.of(acknowledged("a", ""))));
        assertTrue(foreign.getMessage().contains("not yet reached"), foreign.getMessage());
    }

    @Test void anActionThatRequiresAReceiptIsNeverAdmittedWithout() {
        var plan = plan();
        assertThrows(IllegalArgumentException.class, () -> ActorReportContract.admit(plan, ACKS, List.of()), "the acknowledgments were not reported");
        assertThrows(IllegalArgumentException.class, () -> ActorReportContract.admit(plan, READ, List.of(acknowledged("a", ""))), "no read receipt");
        assertDoesNotThrow(() -> ActorReportContract.admit(plan, ACKS, List.of(acknowledged("a", ""))));
        assertDoesNotThrow(() -> ActorReportContract.admit(plan, READ, List.of(acknowledged("a", ""), read(ReadIsolation.READ_UNCOMMITTED, "a"))));
    }

    @Test void aMalformedReceiptIsRefusedAsItIsReported() {
        var plan = plan();
        assertThrows(IllegalArgumentException.class, () -> ActorReportContract.admit(plan, ACKS, List.of(acknowledged("not-what-was-queued", ""))),
                "an acknowledgment of a value that was never queued");
        assertThrows(IllegalArgumentException.class, () -> ActorReportContract.admit(plan, ACKS, List.of(acknowledged("a", "boom"))),
                "an acknowledgment carrying an error is not the acknowledgment of the send");
        // A read at another isolation than the action's is another action's receipt shape: still a read for this action
        assertDoesNotThrow(() -> ActorReportContract.admit(plan, READ, List.of(acknowledged("a", ""), read(ReadIsolation.READ_COMMITTED, "a"))),
                "the isolation of a read is judged by the oracle on its records, not by admission");
    }

    @Test void aPlanIsAdmittedOnlyForTheActionsWhoseReceiptsTheContractCanEnforceOneAtATime() {
        assertTrue(ActorReportContract.admitsIncrementally(new ActorWorkload.Open("w")));
        assertTrue(ActorReportContract.admitsIncrementally(new ActorWorkload.Readback(ReadIsolation.READ_COMMITTED, List.of())));
        assertFalse(ActorReportContract.admitsIncrementally(new ActorWorkload.WireProduce("wire", 0, 7, "v", 0, 1000)));
        assertFalse(ActorReportContract.admitsIncrementally(new ActorWorkload.Checkpoint("c")), "a checkpoint is the engine's, never reported");
    }

    @Test void anUnknownActionIsRefused() {
        assertThrows(IllegalArgumentException.class, () -> ActorReportContract.admit(plan(), ActionId.legacy(99), List.of()));
    }
}
