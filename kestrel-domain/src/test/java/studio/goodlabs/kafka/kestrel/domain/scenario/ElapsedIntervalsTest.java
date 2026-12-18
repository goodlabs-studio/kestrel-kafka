// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.IntervalReport;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;

/**
 * The elapsed-time obligations of a typed plan (algebra F7, consolidation slice S16): which actions declare one, which the engine performs
 * itself, the floor the engine can enforce on a completion it does not drive, and that no completion a consumer builds can carry the
 * engine's own measurement.
 */
class ElapsedIntervalsTest {
    @Test void everyActionThatDeclaresAnIntervalIsNamedAndTheOthersDeclareNone() {
        assertEquals(5000, ElapsedIntervals.requestedMillis(new ActorWorkload.WaitInterval(5000)).getAsInt());
        assertEquals(2000, ElapsedIntervals.requestedMillis(new ActorWorkload.NoAcks("writer", 2000)).getAsInt());
        assertEquals(3000, ElapsedIntervals.requestedMillis(new ActorWorkload.NoCommittedRecords(0, 3000)).getAsInt());
        assertEquals(4000, ElapsedIntervals.requestedMillis(new ActorWorkload.ReadValuesWindow(0, ReadIsolation.READ_COMMITTED, 4000)).getAsInt());
        assertTrue(ElapsedIntervals.requestedMillis(new ActorWorkload.Open("writer")).isEmpty());
        assertTrue(ElapsedIntervals.requestedMillis(new ActorWorkload.Checkpoint("cut")).isEmpty());
    }

    /**
     * A new action that carries a duration is added to the vocabulary only together with a decision: the engine measures it (it is in
     * {@link ElapsedIntervals}) or its elapsed time is stated here as still the performer's own claim. A duration that nobody decided on would
     * be an obligation that is not judged.
     */
    @Test void everyActionThatCarriesADurationEitherHasItMeasuredOrIsRecordedAsStillClaimed() {
        var carriers = new HashSet<Class<?>>();
        for (var type : ActorWorkload.Action.class.getPermittedSubclasses())
            for (var component : type.getRecordComponents()) if (component.getName().equals("durationMillis")) carriers.add(type);
        var measured = Set.<Class<?>>of(ActorWorkload.WaitInterval.class, ActorWorkload.NoAcks.class, ActorWorkload.NoCommittedRecords.class, ActorWorkload.ReadValuesWindow.class);
        // The poll window (Start to Join) overlaps other actions, so it is not an interval around one invocation; its elapsed time is the client's claim.
        var stillClaimed = Set.<Class<?>>of(ActorWorkload.StartPollWindow.class);
        var undecided = new HashSet<>(carriers);
        undecided.removeAll(measured);
        undecided.removeAll(stillClaimed);
        assertTrue(undecided.isEmpty(), "an action that declares a duration has no decision on who measures it: " + undecided);
        assertTrue(carriers.containsAll(measured), "an interval action the engine measures has no declared duration: " + measured);
    }

    @Test void onlyABareWaitIsPerformedByTheEngineItselfAndNoObservationIntervalIs() {
        assertTrue(ElapsedIntervals.enginePerformed(new ActorWorkload.WaitInterval(1)));
        assertFalse(ElapsedIntervals.enginePerformed(new ActorWorkload.NoAcks("writer", 1)));
        assertFalse(ElapsedIntervals.enginePerformed(new ActorWorkload.NoCommittedRecords(0, 1)));
        assertFalse(ElapsedIntervals.enginePerformed(new ActorWorkload.ReadValuesWindow(0, ReadIsolation.READ_COMMITTED, 1)));
    }

    @Test void theFloorOfACompletionIsTheSumOfTheIntervalsOfThePlanWhichRunOneAfterAnother() {
        var plan = new PlanBuilder().operations(List.of(
                new ActorWorkload.Open("writer"), new ActorWorkload.WaitInterval(1500), new ActorWorkload.NoCommittedRecords(0, 500),
                new ActorWorkload.QueueProduce("writer", List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(0), "v"))),
                new ActorWorkload.NoAcks("writer", 250), new ActorWorkload.AwaitAcks("writer", 1000), new ActorWorkload.Close("writer"))).build("t",List.of(ActorWorkload.Actor.producer("writer", 1)), List.of());
        assertEquals(2250, ElapsedIntervals.totalMillis(Optional.of(plan)));
        assertEquals(0, ElapsedIntervals.totalMillis(Optional.empty()));
    }

    @Test void anIntervalThatEndedBeforeItsDeclaredTimeIsNotAReceiptAndTheReceiptKeepsBothTimes() {
        var interval = new IntervalReport.Interval(ActionId.generated(2), 5000, 5003);
        assertEquals(5000, interval.requestedMillis());
        assertEquals(5003, interval.elapsedMillis());
        assertThrows(IllegalArgumentException.class, () -> new IntervalReport.Interval(ActionId.generated(2), 5000, 4999));
        assertThrows(IllegalArgumentException.class, () -> new IntervalReport(List.of()));
    }

    /** The consumer-supplied completion is the external lane's; it cannot carry the engine's measurement, so it cannot report that time passed. */
    @Test void aConsumerCannotSupplyTheEnginesMeasurementInACompletion() {
        var plan = new PlanBuilder().operations(List.of(
                new ActorWorkload.Open("writer"), new ActorWorkload.WaitInterval(60_000), new ActorWorkload.Close("writer"))).build("t",List.of(ActorWorkload.Actor.producer("writer", 1)), List.of());
        var ids = plan.ids();
        var honest = new ActorReportContract.Completion(ids, List.of("writer"), List.of());
        ActorReportContract.validateJava(plan, honest);
        var forged = new ActorReportContract.Completion(ids, List.of("writer"),
                List.<studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations>of(new IntervalReport(List.of(new IntervalReport.Interval(ids.get(1), 60_000, 60_000)))));
        var refused = assertThrows(IllegalArgumentException.class, () -> ActorReportContract.validateJava(plan, forged));
        assertTrue(refused.getMessage().contains("foreign report type"), refused.getMessage());
        // the same holds for a window's own account of how long it read: it is admitted as the client's claim, and never the obligation
        assertTrue(new ActorReadReport.Read(ids.get(0), ActorReadReport.Kind.NO_COMMITTED_RECORDS, ReadIsolation.READ_COMMITTED, 60_000, List.of()).elapsedMillis() == 60_000);
    }
}
