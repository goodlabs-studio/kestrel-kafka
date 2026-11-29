// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import studio.goodlabs.kafka.kestrel.domain.compatibility.RuntimePremise;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import java.util.ArrayList;
import java.util.List;

/** The pure check of runtime premises against an observed trace. */
public final class PremiseEvaluator {

    private PremiseEvaluator() {}

    /** The premises the trace does not bear out, described. Empty means every premise held. */
    public static List<String> violations(List<RuntimePremise> premises, List<ScenarioEvent> trace) {
        List<String> violated = new ArrayList<>();
        for (RuntimePremise premise : premises) {
            if (premise instanceof RuntimePremise.ApiVersionObserved observed) {
                if (!holds(observed, trace)) {
                    violated.add("expected " + observed);
                }
            } else {
                // Java 17 cannot check a switch over a sealed type, so an unknown premise fails loudly:
                // an unverified premise must never read as one that held.
                throw new IllegalStateException("no evaluation for runtime premise " + premise.getClass().getName());
            }
        }
        return List.copyOf(violated);
    }

    private static boolean holds(RuntimePremise.ApiVersionObserved premise, List<ScenarioEvent> trace) {
        for (ScenarioEvent event : trace) {
            if (event instanceof ScenarioEvent.RequestObserved request
                    && request.api().equals(premise.api())
                    && premise.versions().containsVersion(request.version())) {
                return true;
            }
        }
        return false;
    }
}
