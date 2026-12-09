// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.fault;

import java.util.Objects;

/**
 * The {@code nth} (1-based) matching request within {@code scope}, and how long the rule goes on firing from there: once (the
 * default), for the next {@code times} matching requests (counted), or for every matching request from the {@code nth} on
 * ({@code times} is {@link #PERSISTENT}). The lifetime changes how many requests a rule acts on, never what counts as one: the
 * counting unit is still the request.
 *
 * <p>Counting starts when the rule is armed, on arrival of the request and not on its completion, and a retried request is
 * a new request. A rule that fires more than once needs the lifetime capability it asks for
 * ({@code fault.lifetime.counted} or {@code fault.lifetime.persistent}); a backend without it refuses the rule rather than
 * firing it once.
 */
public record Occurrence(int nth, OccurrenceScope scope, int times) {

    /** {@code times} of a rule that fires for every matching request from the nth on, until it is disarmed. */
    public static final int PERSISTENT = -1;

    public Occurrence {
        if (nth < 1) {
            throw new IllegalArgumentException("occurrence is 1-based: " + nth);
        }
        Objects.requireNonNull(scope, "scope");
        if (times < 1 && times != PERSISTENT) {
            throw new IllegalArgumentException("a rule fires for at least one request, or persistently: " + times);
        }
    }

    /** The nth matching request, once. */
    public Occurrence(int nth, OccurrenceScope scope) {
        this(nth, scope, 1);
    }

    /** Every matching request from the nth on. */
    public static Occurrence persistent(int nth, OccurrenceScope scope) {
        return new Occurrence(nth, scope, PERSISTENT);
    }

    /** Whether the rule fires more than once. */
    public boolean repeats() {
        return times != 1;
    }

    /** Whether it fires for every matching request from the nth on. */
    public boolean isPersistent() {
        return times == PERSISTENT;
    }
}
