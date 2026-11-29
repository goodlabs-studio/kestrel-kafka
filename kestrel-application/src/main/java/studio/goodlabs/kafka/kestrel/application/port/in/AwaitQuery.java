// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.in;

import java.util.Objects;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;

/**
 * "From this position, until this match" (ADR-0014 amendment P1). {@code from} makes a wait that starts late still
 * succeed when the event already happened, because it replays from the position; a position the backend no longer
 * retains is {@link Awaited.Lost}, never a silent start from the oldest retained event.
 */
public record AwaitQuery(ReplayPosition from, EventMatch match) {

    public AwaitQuery {
        Objects.requireNonNull(from, "from");
        Objects.requireNonNull(match, "match");
    }

    /** From the first event of the session. */
    public static AwaitQuery fromStart(EventMatch match) {
        return new AwaitQuery(ReplayPosition.startOfSession(), match);
    }
}
