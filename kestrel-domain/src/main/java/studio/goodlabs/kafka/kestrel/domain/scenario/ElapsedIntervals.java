// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.Optional;
import java.util.OptionalInt;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Action;

/**
 * The elapsed-time obligations of a typed actor plan (operation and evidence algebra F7, consolidation slice S16): the actions whose
 * declared duration is itself the evidence, because absence can only be shown over an interval. {@code WaitInterval} is the bare
 * interval; {@code NoAcks}, {@code NoCommittedRecords} and {@code ReadValuesWindow} are observation intervals that observe for exactly that
 * long and never return early.
 *
 * <p><b>Time is the engine's, never a performer's claim.</b> The engine measures the interval on the run's own clock and refuses a
 * completion that arrived before the declared time had passed ({@code Invalid}); a performer cannot satisfy the obligation by reporting
 * that it elapsed. A {@code WaitInterval} is therefore performed by the engine itself and is never handed to a binding (like a
 * checkpoint it has no client operation to perform); an observation interval is performed by the binding and measured around its
 * invocation. A completion supplied whole by a consumer (the external lane) cannot be measured action by action, so the engine bounds it
 * below: the workload cannot complete before the intervals of its plan, which run one after another, have elapsed since it was activated.
 */
public final class ElapsedIntervals {
    private ElapsedIntervals() {}

    /** The declared duration of an interval action, in milliseconds; empty for an action that declares none. */
    public static OptionalInt requestedMillis(Action action) {
        if (action instanceof ActorWorkload.WaitInterval a) return OptionalInt.of(a.durationMillis());
        if (action instanceof ActorWorkload.NoAcks a) return OptionalInt.of(a.durationMillis());
        if (action instanceof ActorWorkload.NoCommittedRecords a) return OptionalInt.of(a.durationMillis());
        if (action instanceof ActorWorkload.ReadValuesWindow a) return OptionalInt.of(a.durationMillis());
        return OptionalInt.empty();
    }

    /** Whether the engine performs this action itself: no binding is ever handed it, and it needs no capability of one. */
    public static boolean enginePerformed(Action action) {
        return action instanceof ActorWorkload.WaitInterval;
    }

    /** The least time a workload of this plan can take: the intervals of its actions, which are performed one after another. */
    public static long totalMillis(Optional<ActorWorkload> plan) {
        long total = 0;
        if (plan.isPresent()) for (var planned : plan.get().actions()) total += requestedMillis(planned.action()).orElse(0);
        return total;
    }
}
