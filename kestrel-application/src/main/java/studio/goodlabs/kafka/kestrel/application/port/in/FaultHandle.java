// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.in;

import java.time.Duration;
import java.util.List;
import java.util.OptionalLong;
import studio.goodlabs.kafka.kestrel.domain.event.HoldOutcome;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;

/**
 * The caller's handle on one armed fault rule (#68, ADR-0015). Arming returns it once the backend has
 * acknowledged the rule; it counts what the backend observed for the rule and offers bounded waits that
 * cannot miss an event because the handle reads the session's events <em>from the cursor arming
 * returned</em>, so an event that happened before the wait is called is found, not awaited again.
 *
 * <p>Counts and waits read the observation stream, so they need a session that supports observation;
 * otherwise they throw {@code BackendError.CapabilityMissing} (they never answer from nothing). The
 * counts are what has been <em>delivered</em> so far: eventually consistent with the backend, and
 * never a proof that something did not happen (a live prefix, ADR-0006). A fault is not proven by its
 * own event alone: whether the application saw it is for the workload's evidence and the assertions.
 *
 * <p>Thread-safe. {@link #disarm()} (and {@link #close()}) is idempotent and releases the handle's
 * subscription; a handle that is never released is released by {@link FaultLifecycle#disarmAll()}.
 *
 * <p>This handle is the way to arm a rule that must be tracked: a rule armed through the raw
 * {@code FaultInjectionPort} has no handle and is not in the lifecycle's ledger.
 */
public interface FaultHandle extends AutoCloseable {

    RuleId id();

    /** The sequence of the rule's {@code RuleArmed} event; empty when observation was not negotiated. */
    OptionalLong replayCursor();

    FaultState state();

    /** How many times the rule's trigger fired ({@code RuleMatched}) and the handle has seen it. */
    int hits();

    /** How many times the rule's action was recorded as executed ({@code FaultApplied}) and the handle has seen it. */
    int applied();

    /**
     * Waits until the rule's trigger has fired. For a rule that applies nothing ({@code Observe}) this is
     * {@link #waitFired}.
     *
     * @param timeout positive
     */
    FaultWait waitMatched(Duration timeout);

    /**
     * Waits until the rule has fired: for a rule that acts, its action was recorded as executed
     * ({@code FaultApplied}); for an observe-only rule, its match. Succeeds at once if that already
     * happened.
     *
     * @param timeout positive
     */
    FaultWait waitFired(Duration timeout);

    /**
     * Releases what this hold rule holds now and returns the established outcome of every hold it has made, in order
     * (ADR-0015 section 3a). Only a rule armed with {@code HoldRequest} or {@code WithholdResponse} can be released;
     * wait for it to fire ({@link #waitFired}) first, since a rule that holds nothing yet is
     * {@code BackendError.NotFound}. Repeatable: a hold already released, or discarded by a lost connection or a
     * closed session, reports what happened to it (a release after a discard returns the discard and processes
     * nothing). {@code RELEASED} says processing resumed or the response is written, not that the request took
     * effect: that is for a witness.
     *
     * <p>Release is a mutation, so a failure that does not say whether it took effect is
     * {@code BackendError.Unresolved}; the trace (a {@code RequestHoldResolved} or {@code ResponseReleased}) is the
     * evidence to reconcile by. {@code disarm()} never releases or discards a hold already made: an unreleased hold
     * ends with the session, which discards it and records it.
     *
     * <p>A handle is the lifetime of one arming of its rule. Each arming of a rule id is a distinct generation: a
     * release resolves only what the latest arming made, a hold an earlier arming made stays held until its
     * connection is lost or the session closes, and a handle that was disarmed never releases (fail closed: the same
     * id may be armed again, and a release by id must not reach that arming's holds).
     *
     * @throws IllegalStateException if this handle's rule is not a hold rule, or if this handle was disarmed
     */
    List<HoldOutcome> release();

    /**
     * Waits until the hold this rule made has its terminal resolution <em>recorded</em>: a
     * {@code RequestHoldResolved} for a request hold, a {@code ResponseReleased} for a withheld response. Succeeds at
     * once if that already happened. Like every wait it is a read of the trace, so a timeout is not "never", and a
     * discard is the positive evidence that a request was not processed.
     *
     * @param timeout positive
     * @throws IllegalStateException if this handle's rule is not a hold rule
     */
    FaultWait waitResolved(Duration timeout);

    /**
     * Asks the backend to remove the rule. Idempotent once it has succeeded; if the backend fails the handle
     * stays armed (and visible in {@link FaultLifecycle#armed()}) so the call can be repeated. Requests the
     * rule already matched are unaffected, so a {@code FaultApplied} of one of them can still be recorded
     * after this call; a handle that has been released no longer listens for it.
     */
    void disarm();

    /** {@link #disarm()}. */
    @Override
    default void close() {
        disarm();
    }
}
