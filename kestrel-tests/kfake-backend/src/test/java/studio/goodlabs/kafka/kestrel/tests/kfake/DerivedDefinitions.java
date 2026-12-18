// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.util.ArrayList;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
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

    /**
     * The same experiment with the fault that moves the group's coordinator on the first offset commit replaced by one that answers that commit with {@code errorCode} instead: the
     * original transaction cannot commit, so the fresh session recovers it by reprocessing the input. Everything else the definition states is as it was except the assertion that the
     * coordinator moved, which no longer applies: that the fault was applied is still awaited by the step that waits for it, and the verdict is read from the logs and the offset.
     */
    static PortableScenario refusedOffsetCommit(PortableScenario definition, int errorCode) {
        var scenario = definition.scenario();
        var steps = new ArrayList<studio.goodlabs.kafka.kestrel.domain.scenario.Step>();
        studio.goodlabs.kafka.kestrel.domain.fault.RuleId rule = null;
        for (var step : scenario.steps()) {
            if (step instanceof studio.goodlabs.kafka.kestrel.domain.scenario.Step.Inject inject) {
                rule = inject.rule().id();
                steps.add(new studio.goodlabs.kafka.kestrel.domain.scenario.Step.Inject(new studio.goodlabs.kafka.kestrel.domain.fault.FaultRule(rule, inject.rule().selector(), inject.rule().phase(),
                        new studio.goodlabs.kafka.kestrel.domain.fault.RuleAction.ReturnError(studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode.of(errorCode)))));
            } else steps.add(step);
        }
        if (rule == null) throw new IllegalArgumentException("the definition injects no fault");
        var assertions = new ArrayList<Assertion>();
        for (var assertion : scenario.assertions())
            if (!(assertion instanceof studio.goodlabs.kafka.kestrel.domain.assertion.GroupMoveTriggerOracle)) assertions.add(assertion);
        return new PortableScenario(new Scenario(scenario.name(), scenario.cluster(), scenario.requirements(), steps, assertions, scenario.deadline(), scenario.compatibility(),
                scenario.variants(), scenario.premises(), scenario.resolvedFrom()), definition.workload());
    }

    /** The same experiment with every answer the definition states turned into the explicit statement that the answer is observed only (every receipt is still required). */
    static PortableScenario observedOnly(PortableScenario definition) {
        var scenario = definition.scenario();
        var assertions = new ArrayList<Assertion>();
        for (var assertion : scenario.assertions())
            assertions.add(assertion instanceof ActionAnswerOracle answers
                    ? new ActionAnswerOracle(answers.answers().stream().<ActionAnswerOracle.Answer>map(a -> new ActionAnswerOracle.Observed(a.action())).toList()) : assertion);
        return new PortableScenario(new Scenario(scenario.name(), scenario.cluster(), scenario.requirements(), scenario.steps(), assertions, scenario.deadline(), scenario.compatibility(),
                scenario.variants(), scenario.premises(), scenario.resolvedFrom()), definition.workload());
    }
}
