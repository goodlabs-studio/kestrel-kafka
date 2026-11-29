// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

/** How an oracle compares a number it read with the number it was given. */
public enum Comparison {
    AT_LEAST("at least"),
    AT_MOST("at most"),
    EXACTLY("exactly");

    private final String words;

    Comparison(String words) {
        this.words = words;
    }

    /** Whether {@code actual} satisfies this comparison with {@code expected}. */
    public boolean holds(long actual, long expected) {
        switch (this) {
            case AT_LEAST:
                return actual >= expected;
            case AT_MOST:
                return actual <= expected;
            default:
                return actual == expected;
        }
    }

    /** "at least", "at most" or "exactly". */
    public String words() {
        return words;
    }
}
