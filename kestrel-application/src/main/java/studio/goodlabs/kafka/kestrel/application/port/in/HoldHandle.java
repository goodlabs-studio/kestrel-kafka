// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.in;

import java.time.Duration;
import java.util.Optional;
import studio.goodlabs.kafka.kestrel.domain.event.HoldId;
import studio.goodlabs.kafka.kestrel.domain.event.HoldOutcome;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;

/**
 * One hold that a hold rule has made, observed in the trace (ADR-0015 section 3a): a request held before it was applied, or
 * a response withheld. It has its own lifetime, separate from the rule's: disarming the rule never releases it, and a hold that
 * nobody releases ends with its connection or the session, which discards it and records that.
 *
 * <p>The backend resolves a hold by the rule that made it, so {@link #release()} resolves what the rule holds now; the
 * outcome it returns is this hold's own, explicit and repeatable (a release after a discard returns the discard).
 * {@code RELEASED} says processing resumed or the response is written, never that the request took effect: that is for
 * a witness. There is no abort: the backend contract has a release and a discard by loss of the connection or the
 * session, and an operation the backend cannot do is not offered.
 */
public interface HoldHandle {

    /** The rule that made the hold. */
    RuleId rule();

    /** The request that is held, or whose response is withheld. */
    RequestId request();

    /**
     * The backend's hold id, when the trace has reported it: a withheld response names it when it is withheld; a request
     * hold is named only when it resolves, so it is empty until then.
     */
    Optional<HoldId> holdId();

    /**
     * Releases what the rule holds now and returns the established outcome of this hold. A mutation: a failure that does not
     * say whether it took effect is {@code BackendError.Unresolved} and the trace is the evidence to reconcile by.
     *
     * @throws IllegalStateException if the rule's handle was disarmed (a release by rule id must never reach the holds of a
     *     later arming of the same id)
     */
    HoldOutcome release();

    /**
     * Waits until this hold has its terminal resolution <em>recorded</em>. Like every wait it is a read of the trace, so a
     * timeout is not "never", and a discard is the positive evidence that a request was not processed.
     *
     * @param timeout positive
     */
    FaultWait waitResolved(Duration timeout);
}
