// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.List;
import java.util.Objects;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;

/**
 * The elapsed time of each interval action of a typed plan, <b>measured by the engine</b> on the run's own clock around the action (operation and
 * evidence algebra F7, slice S16): the requested time and the time that actually passed. It is the engine's own record, never a performer's
 * claim: no completion a consumer supplies can carry one (it is not part of the receipt vocabulary a performer may report), and the engine
 * never builds one for an interval that was cut short, because that run is {@code Invalid}.
 */
public record IntervalReport(List<Interval> intervals) implements WorkloadObservations {
    public IntervalReport {
        intervals = List.copyOf(intervals);
        if (intervals.isEmpty()) throw new IllegalArgumentException("an interval report has at least one interval");
    }

    /** One interval action: the milliseconds the plan declared and the milliseconds the engine measured, never fewer. */
    public record Interval(ActionId action, long requestedMillis, long elapsedMillis) {
        public Interval {
            Objects.requireNonNull(action, "action");
            if (requestedMillis < 0 || elapsedMillis < requestedMillis)
                throw new IllegalArgumentException("an interval that ended before the time it declared is not a receipt");
        }
    }
}
