// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host;

import java.util.Objects;

/**
 * The bounds of the host-driven binding session (feature scenario.binding-session.v1), host constants advertised to the consumer in
 * {@code Attached}. Provisional, never normative. Every bound is a duration of the session's own scheduler ({@link BindingTimers}).
 *
 * @param attachMillis how long a run waits for its consumer to attach before it ends {@code INFRASTRUCTURE_ERROR} (nothing is provisioned then)
 * @param reattachMillis how long a lost session may take to reattach before the run ends {@code INFRASTRUCTURE_ERROR("binding lost")}
 * @param heartbeatMillis the interval between pings of an attached session
 * @param missBudget the consecutive pings that may go unanswered before the session is treated as lost
 * @param openMillis how long the consumer may take to open its clients
 * @param cleanupMillis how long the consumer may take to release its clients after a finish or a cancel
 * @param actionMillis the most one invocation may take; the run's remaining deadline caps it further
 * @param timers the clock and scheduler of every session
 */
public record BindingLimits(long attachMillis, long reattachMillis, long heartbeatMillis, int missBudget, long openMillis, long cleanupMillis,
        long actionMillis, BindingTimers timers) {

    public BindingLimits {
        if (attachMillis < 1 || reattachMillis < 1 || heartbeatMillis < 1 || missBudget < 1 || openMillis < 1 || cleanupMillis < 1 || actionMillis < 1) {
            throw new IllegalArgumentException("every binding limit must be at least 1");
        }
        Objects.requireNonNull(timers, "timers");
    }

    public static BindingLimits defaults() {
        return new BindingLimits(30_000, 30_000, 5_000, 3, 60_000, 15_000, 120_000, BindingTimers.system());
    }

    public BindingLimits withTimers(BindingTimers value) {
        return new BindingLimits(attachMillis, reattachMillis, heartbeatMillis, missBudget, openMillis, cleanupMillis, actionMillis, value);
    }

    public BindingLimits withAttachMillis(long value) {
        return new BindingLimits(value, reattachMillis, heartbeatMillis, missBudget, openMillis, cleanupMillis, actionMillis, timers);
    }

    public BindingLimits withReattachMillis(long value) {
        return new BindingLimits(attachMillis, value, heartbeatMillis, missBudget, openMillis, cleanupMillis, actionMillis, timers);
    }

    public BindingLimits withHeartbeat(long intervalMillis, int missBudget) {
        return new BindingLimits(attachMillis, reattachMillis, intervalMillis, missBudget, openMillis, cleanupMillis, actionMillis, timers);
    }

    public BindingLimits withOpenMillis(long value) {
        return new BindingLimits(attachMillis, reattachMillis, heartbeatMillis, missBudget, value, cleanupMillis, actionMillis, timers);
    }

    public BindingLimits withCleanupMillis(long value) {
        return new BindingLimits(attachMillis, reattachMillis, heartbeatMillis, missBudget, openMillis, value, actionMillis, timers);
    }

    public BindingLimits withActionMillis(long value) {
        return new BindingLimits(attachMillis, reattachMillis, heartbeatMillis, missBudget, openMillis, cleanupMillis, value, timers);
    }
}
