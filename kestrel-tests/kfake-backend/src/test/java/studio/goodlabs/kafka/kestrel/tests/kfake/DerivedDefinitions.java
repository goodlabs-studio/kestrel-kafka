// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.util.ArrayList;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.PlannedAction;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;

/**
 * Experiments derived from a catalogue revision by changing one stated input, as a consumer's own test would derive them (the catalogue definition and its digest are
 * never touched): the derived definition has no revision and its own digest, which the Java and the remote surface compute alike.
 */
final class DerivedDefinitions {
    private DerivedDefinitions() {}

    /** The same experiment with every exact Produce request of the plan sent at {@code version}: the version is the only difference. */
    static PortableScenario exactProduceAt(PortableScenario definition, int version) {
        var workload = definition.workload().actorPlan().orElseThrow();
        var actions = new ArrayList<PlannedAction>();
        for (var planned : workload.actions())
            actions.add(planned.action() instanceof ActorWorkload.WireProduce p
                    ? new PlannedAction(planned.id(), new ActorWorkload.WireProduce(p.actor(), p.partition(), version, p.value(), p.timeoutMillis(), p.topic())) : planned);
        var scenario = definition.scenario();
        return new PortableScenario(new Scenario(scenario.name(), scenario.cluster(), scenario.requirements(), scenario.steps(), scenario.assertions(), scenario.deadline(), scenario.compatibility(),
                scenario.variants(), scenario.premises(), scenario.resolvedFrom()),
                new studio.goodlabs.kafka.kestrel.domain.scenario.WorkloadContract.ActorPlan(
                        new ActorWorkload(workload.topic(), workload.actors(), actions, workload.interventionCheckpoints(), workload.initiallyAbsentPartitions())));
    }
}
