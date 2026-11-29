// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import studio.goodlabs.kafka.kestrel.domain.compatibility.Verdict;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * The exact, three-valued selection of a variant (ADR-0007). There is no priority order and no
 * first match: a variant is selected only when it is the one established to apply and every
 * other variant is established not to. Pure.
 */
public final class VariantSelector {

    /** A variant's applicability verdict, over all its (shared and own) requirements. */
    public record Candidate(ScenarioVariant variant, Verdict verdict) {
        public Candidate {
            Objects.requireNonNull(variant, "variant");
            Objects.requireNonNull(verdict, "verdict");
        }
    }

    public sealed interface Selection {
        /** Exactly one variant is satisfied and all others are unsatisfied. */
        record Selected(ScenarioVariant variant) implements Selection {}

        /** More than one variant is satisfied for this target: a definition error. */
        record Ambiguous(List<ScenarioVariant> satisfied) implements Selection {
            public Ambiguous {
                satisfied = List.copyOf(satisfied);
            }
        }

        /** Every variant is established not to apply. */
        record NoneApplies() implements Selection {}

        /**
         * Some variant is indeterminate, so the satisfied one (if any) cannot be chosen: the
         * indeterminate one might also apply.
         */
        record Unresolved(List<ScenarioVariant> indeterminate) implements Selection {
            public Unresolved {
                indeterminate = List.copyOf(indeterminate);
            }
        }
    }

    private VariantSelector() {}

    public static Selection select(List<Candidate> candidates) {
        if (candidates.isEmpty()) {
            throw new IllegalArgumentException("nothing to select from");
        }
        List<ScenarioVariant> satisfied = new ArrayList<>();
        List<ScenarioVariant> indeterminate = new ArrayList<>();
        for (Candidate candidate : candidates) {
            if (candidate.verdict() == Verdict.SATISFIED) {
                satisfied.add(candidate.variant());
            } else if (candidate.verdict() == Verdict.INDETERMINATE) {
                indeterminate.add(candidate.variant());
            }
        }
        if (satisfied.size() > 1) {
            return new Selection.Ambiguous(satisfied);
        }
        if (!indeterminate.isEmpty()) {
            return new Selection.Unresolved(indeterminate);
        }
        if (satisfied.isEmpty()) {
            return new Selection.NoneApplies();
        }
        return new Selection.Selected(satisfied.get(0));
    }
}
