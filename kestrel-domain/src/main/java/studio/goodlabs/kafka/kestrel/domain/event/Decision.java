// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.event;

/**
 * The three-valued answer of a trace filter. A filter on a field the backend did not report cannot
 * say the event does not match, so {@link #NOT_REPORTED} is never folded into either of the others:
 * an assertion that "no request matched" must refuse to conclude while some were undecidable.
 */
public enum Decision {
    MATCHES,
    DOES_NOT_MATCH,
    /** The event does not carry what the filter needs, or carries a truncated part of it. */
    NOT_REPORTED;

    /** Three-valued and: any mismatch decides, otherwise anything unreported leaves it undecided. */
    public Decision and(Decision other) {
        if (this == DOES_NOT_MATCH || other == DOES_NOT_MATCH) {
            return DOES_NOT_MATCH;
        }
        return this == NOT_REPORTED || other == NOT_REPORTED ? NOT_REPORTED : MATCHES;
    }

    static Decision of(boolean matches) {
        return matches ? MATCHES : DOES_NOT_MATCH;
    }
}
