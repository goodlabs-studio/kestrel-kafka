// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.compatibility;

/**
 * The three-valued result of evaluating a compatibility requirement. {@link #INDETERMINATE}
 * means the source does not know, and is never read as {@link #SATISFIED}.
 */
public enum Verdict {
    SATISFIED,
    UNSATISFIED,
    INDETERMINATE;

    /** Conjunction: one unsatisfied makes the whole unsatisfied, otherwise one unknown makes it unknown. */
    public Verdict and(Verdict other) {
        if (this == UNSATISFIED || other == UNSATISFIED) {
            return UNSATISFIED;
        }
        if (this == INDETERMINATE || other == INDETERMINATE) {
            return INDETERMINATE;
        }
        return SATISFIED;
    }
}
