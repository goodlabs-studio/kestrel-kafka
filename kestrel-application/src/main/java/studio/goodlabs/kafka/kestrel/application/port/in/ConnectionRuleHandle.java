// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.in;

import java.time.Duration;
import java.util.OptionalLong;
import studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;

/**
 * The caller's handle on one armed connection rule (ADR-0015 amendment, ADR-0017 "Connection rules"): the typed
 * mechanism of a fault that acts on accepted connections, not on a request. It is not a {@link FaultHandle}: a
 * connection rule has no match and no application to count, so it has no hits and no {@code waitFired}.
 *
 * <p>The state is what the lifecycle's ledger knows ({@code ARMED} until a disarm of this handle returned), never a
 * count of connections acted on: a stall records nothing when it acts. The only evidence a rule leaves is a refusal,
 * so {@link #waitRefused} is the one wait; a wait on a rule that is not a {@link ConnectionRule.ConnectionAction.Refuse}
 * is refused, because silence would read as absence. A wait reads the trace from the arming's cursor, so a
 * refusal that preceded the call is found, and a timeout is not "never".
 *
 * <p>Thread-safe. {@link #disarm()} (and {@link #close()}) is idempotent once it has succeeded; connections the
 * rule already acted on are unaffected by it, and a stall it holds back is released. A handle that is never disarmed
 * is disarmed by {@link FaultLifecycle#disarmAll(FaultLifecycle.Scope)}.
 */
public interface ConnectionRuleHandle extends AutoCloseable {

    /** What the lifecycle's ledger knows about the rule. */
    enum State {
        /** Acknowledged by the backend and not disarmed through this handle. */
        ARMED,
        /** The backend was asked to remove the rule and did. */
        DISARMED
    }

    RuleId id();

    ConnectionRule rule();

    /** The sequence of the rule's {@code RuleArmed} event; empty when observation was not negotiated. */
    OptionalLong replayCursor();

    State state();

    /**
     * Waits until a connection was refused by this rule: a {@code ConnectionClosed(REFUSED)} caused by the rule's arming.
     * Succeeds at once if that already happened.
     *
     * @param timeout positive
     * @throws IllegalStateException if the rule is not a refuse rule
     * @throws studio.goodlabs.kafka.kestrel.application.port.out.BackendError.CapabilityMissing if the rule was armed
     *     without observation
     */
    FaultWait waitRefused(Duration timeout);

    /**
     * Removes the rule. Idempotent once it has succeeded; if the backend fails the handle stays armed (and visible in
     * {@link FaultLifecycle#armed(FaultLifecycle.Scope)}) so the call can be repeated.
     */
    void disarm();

    /** {@link #disarm()}. */
    @Override
    default void close() {
        disarm();
    }
}
