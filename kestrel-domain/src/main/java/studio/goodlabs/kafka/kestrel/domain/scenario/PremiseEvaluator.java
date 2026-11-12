package studio.goodlabs.kafka.kestrel.domain.scenario;

import studio.goodlabs.kafka.kestrel.domain.compatibility.ApiVersionRange;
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
            if (premise instanceof RuntimePremise.ApiVersionObserved observed && !holds(observed, trace)) {
                violated.add("expected " + observed);
            }
        }
        return List.copyOf(violated);
    }

    private static boolean holds(RuntimePremise.ApiVersionObserved premise, List<ScenarioEvent> trace) {
        for (ScenarioEvent event : trace) {
            if (event instanceof ScenarioEvent.RequestObserved request
                    && request.api().equals(premise.api())
                    && premise.versions().contains(ApiVersionRange.of(request.version(), request.version()))) {
                return true;
            }
        }
        return false;
    }
}
