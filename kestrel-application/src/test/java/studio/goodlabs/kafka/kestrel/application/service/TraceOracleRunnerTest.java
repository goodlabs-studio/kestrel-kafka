// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.NeverObservedOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ObservedOrderOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.RecoveryOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;

/**
 * The trace oracles (D7-10, D7-11, D7-12) through the real runner: they are judged only on the complete trace,
 * a backend that cannot record what an oracle reads makes the scenario {@code Unsupported} before anything is
 * provisioned, and a failed one is {@code Failed}, never a pass.
 */
class TraceOracleRunnerTest {

    private static final ClusterSpecification SPEC =
            new ClusterSpecification(1, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 7));

    private final ScriptedCluster cluster = new ScriptedCluster();

    private static Scenario scenario(Assertion... assertions) {
        return new Scenario("trace-oracles", SPEC, Set.of(), List.<Step>of(new Step.StartWorkload(), new Step.AwaitWorkload()), List.of(assertions), Duration.ofSeconds(20));
    }

    private WorkloadDriver produces(int n) {
        return endpoints -> {
            for (int i = 0; i < n; i++) {
                cluster.only().request(KnownKafkaIds.PRODUCE, "t", 0);
            }
            return new WorkloadObservations() {};
        };
    }

    private ScenarioOutcome run(Scenario scenario, int produces) {
        return new ScenarioExecutionService(cluster, StepScenarioRunner.withWorkload(produces(produces))).execute(scenario);
    }

    @Test
    void anApiThatWasNeverRequestedIsPassedOnTheCompleteTraceAndOneThatWasIsFailed() {
        assertThat(run(scenario(new NeverObservedOracle(KnownKafkaIds.FETCH, Optional.empty())), 2))
                .isInstanceOf(ScenarioOutcome.Passed.class);

        assertThat(run(scenario(new NeverObservedOracle(KnownKafkaIds.PRODUCE, Optional.empty())), 2))
                .isInstanceOfSatisfying(ScenarioOutcome.Failed.class, failed ->
                        assertThat(failed.detail()).contains("2 request(s)"));
    }

    @Test
    void theObservedOrderIsJudgedOnTheCompleteTrace() {
        assertThat(run(scenario(new ObservedOrderOracle(List.of(KnownKafkaIds.PRODUCE, KnownKafkaIds.PRODUCE))), 2))
                .isInstanceOf(ScenarioOutcome.Passed.class);

        assertThat(run(scenario(new ObservedOrderOracle(List.of(KnownKafkaIds.PRODUCE, KnownKafkaIds.PRODUCE))), 1))
                .as("one Produce was observed, not two")
                .isInstanceOf(ScenarioOutcome.Failed.class);
    }

    @Test
    void aBackendThatCannotRecordResponseErrorsMakesARecoveryOracleUnsupportedBeforeProvisioning() {
        ScenarioOutcome outcome = run(
                scenario(new RecoveryOracle(new RuleId("fail"), KnownKafkaIds.PRODUCE, Duration.ofSeconds(1))), 1);

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Unsupported.class, unsupported -> {
            assertThat(unsupported.missing()).as("exactly what the oracle reads and the backend lacks")
                    .contains(ObservationCapabilities.RESPONSE_WRITTEN, ObservationCapabilities.RESPONSE_ERRORS);
            assertThat(unsupported.missing()).doesNotContain(new CapabilityId("observation.events"));
        });
        assertThat(cluster.sessions).as("nothing was provisioned for a scenario that cannot be judged").isEmpty();
    }
}
