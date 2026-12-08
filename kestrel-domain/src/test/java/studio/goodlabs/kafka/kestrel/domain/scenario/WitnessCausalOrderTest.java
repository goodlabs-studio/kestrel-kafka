// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;

/**
 * A frontier witness must be taken after the event it is supposed to substantiate has been observed, not merely after the operation
 * that might eventually produce that event has started. Within a workload checkpoint, a frontier-placed witness that precedes a step
 * which waits for an event (a hold, a fault match or application, an observation) would be placed before that event, so an assertion
 * that correlates the event with the frontier could pass or fail depending on timing alone.
 *
 * <p>A rule injected (or an observation prepared) after the frontier witness, inside the same checkpoint, cannot have produced its event before the frontier, so
 * waiting for it afterwards is ordered by construction. The hazard is waiting for the event of a rule that was already armed when
 * the frontier was taken: its event may fall on either side of the frontier, decided only by timing. Each frontier witness is its own
 * boundary, so the rules armed after an earlier one do not count for a later one.
 *
 * <p>This is a lint over the existing catalogue, not a proof of causal correctness and not a restriction on scenarios in general: not
 * every wait after a frontier witness is wrong. Whether a given order is required depends on what the scenario's assertions correlate.
 */
class WitnessCausalOrderTest {
    /** The rule whose event the step waits for, if it waits for one. */
    private static java.util.Optional<studio.goodlabs.kafka.kestrel.domain.fault.RuleId> awaitedRule(Step step) {
        if (step instanceof Step.AwaitHold w) return java.util.Optional.of(w.rule());
        if (step instanceof Step.AwaitFaultMatched w) return java.util.Optional.of(w.rule());
        if (step instanceof Step.AwaitFaultApplied w) return java.util.Optional.of(w.rule());
        if (step instanceof Step.AwaitObservation w) return java.util.Optional.of(w.id());
        return java.util.Optional.empty();
    }

    private static boolean placedByFrontier(Step step) {
        return step instanceof Step.Witness w && w.request().minimum().satisfies(ConsistencyGuarantee.AT_LEAST_FRONTIER);
    }

    /** Every (scenario, checkpoint) whose frontier witness comes before a wait for an event inside the same checkpoint. */
    static List<String> violations() {
        var found = new ArrayList<String>();
        for (var entry : Catalogue.list()) {
            var steps = entry.scenario().steps();
            for (int i = 0; i < steps.size(); i++) {
                if (!(steps.get(i) instanceof Step.AwaitWorkloadCheckpoint checkpoint)) continue;
                boolean frontierTaken = false;
                var injectedAfterFrontier = new java.util.HashSet<studio.goodlabs.kafka.kestrel.domain.fault.RuleId>();
                for (int j = i + 1; j < steps.size(); j++) {
                    var step = steps.get(j);
                    if (step instanceof Step.ResumeWorkload resume && resume.name().equals(checkpoint.name())) break;
                    if (placedByFrontier(step)) {
                        // Each frontier witness is its own boundary: only rules armed after this one are ordered by construction.
                        frontierTaken = true;
                        injectedAfterFrontier.clear();
                    }
                    else if (frontierTaken && step instanceof Step.Inject inject) injectedAfterFrontier.add(inject.rule().id());
                    else if (frontierTaken && step instanceof Step.PrepareObservation prepare) injectedAfterFrontier.add(prepare.id());
                    else if (frontierTaken && awaitedRule(step).filter(rule -> !injectedAfterFrontier.contains(rule)).isPresent())
                        found.add(entry.id() + " @" + checkpoint.name() + ": " + step.getClass().getSimpleName()
                                + " waits for a rule armed before the frontier witness was taken");
                }
            }
        }
        return found;
    }

    @Test void noCheckpointTakesAFrontierWitnessBeforeAnEventOfAnAlreadyArmedRuleThatItWaitsFor() {
        var found = violations();
        assertTrue(found.isEmpty(), "frontier witnesses placed before the event they wait for:\n" + String.join("\n", found));
    }
}
