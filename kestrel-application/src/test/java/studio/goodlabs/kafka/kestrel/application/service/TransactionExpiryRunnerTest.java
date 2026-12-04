// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.assertion.EvidenceAssertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.assertion.Evidence;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.scenario.Steps;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import static org.junit.jupiter.api.Assertions.*;

class TransactionExpiryRunnerTest {
    private static final StateQuery.TransactionState QUERY = new StateQuery.TransactionState("txn");
    private static final Step START = new Step.StartWorkload();
    private static final Step PAUSE = new Step.AwaitWorkloadCheckpoint("open");
    private static final Step INITIAL = new Step.Witness("ongoing", StateRequest.unordered(QUERY), Step.WitnessTiming.WHEN_REACHED);
    private static final Step EXPIRY = new Step.AwaitTransactionExpiry("expired", "ongoing", "txn", 2000, Duration.ofSeconds(5));
    private static final Step RESUME = new Step.ResumeWorkload("open");
    private static final Step FINISH = new Step.AwaitWorkload();

    private void checkTransition(boolean changedIdentity) {
        var capabilities = new HashSet<>(ScriptedCluster.EVERYTHING);
        capabilities.add(CoreCapabilities.STATE_INSPECTION);
        capabilities.add(QUERY.capability());
        var cluster = new ScriptedCluster(Set.copyOf(capabilities));
        var reads = new AtomicInteger();
        var resumed = new AtomicBoolean();
        cluster.stateScript = request -> {
            boolean open = reads.getAndIncrement() == 0;
            long pid = !open && changedIdentity ? 6 : 5;
            return StateSnapshot.unordered(QUERY, new StateValue.TransactionStateValue("txn", true,
                    open ? "Ongoing" : "Empty", pid, open ? 1 : 2, 2000,
                    open ? OptionalLong.of(100) : OptionalLong.empty(),
                    open ? List.of(new TopicPartition("orders", 0)) : List.of()), "scripted");
        };
        var runner = StepScenarioRunner.withWorkload((WorkloadDriver.Cooperative) (endpoints, checkpoints) -> {
            checkpoints.checkpoint("open");
            resumed.set(true);
            assertEquals(2, reads.get(), "resume follows both independent state reads");
            return new WorkloadObservations() {};
        });
        var scenario = new Scenario("expiry", new ClusterSpecification(1, List.of(new TopicSpec("orders", 1)), KafkaTarget.of(3, 7)),
                Set.of(), List.of(START, PAUSE, INITIAL, EXPIRY, RESUME, FINISH), List.of(new EvidenceAssertion() {
                    @Override public String name() { return "expired transaction retained"; }
                    @Override public List<WitnessRequirement> witnesses() {
                        return List.of(new WitnessRequirement("ongoing", QUERY.kind(), ConsistencyGuarantee.UNORDERED), new WitnessRequirement("expired", QUERY.kind(), ConsistencyGuarantee.UNORDERED));
                    }
                    @Override public AssertionResult evaluate(Evidence evidence) {
                        return TransactionExpiryEvidence.expired(TransactionExpiryEvidence.initial(evidence.witness("ongoing"), QUERY, 2000), evidence.witness("expired"), QUERY)
                                ? AssertionResult.pass(name()) : AssertionResult.fail(name(), "not expired");
                    }
                }), Duration.ofSeconds(10));
        var outcome = new ScenarioExecutionService(cluster, runner).execute(scenario);
        if (changedIdentity) {
            assertInstanceOf(ScenarioOutcome.InfrastructureError.class, outcome);
            assertFalse(resumed.get(), "contradictory state must not resume the workload");
        } else {
            assertInstanceOf(ScenarioOutcome.Passed.class, outcome);
            assertTrue(resumed.get());
        }
        assertEquals(2, reads.get());
    }

    @Test void witnessedTransitionAuthorizesResume() { checkTransition(false); }
    @Test void identityChangeNeverAuthorizesResume() { checkTransition(true); }
    @Test void waitRequiresCausallyEarlierWitnessAndQuiescentCheckpoint() {
        assertTrue(Steps.problem(List.of(START, PAUSE, EXPIRY, RESUME, FINISH)).isPresent());
        assertTrue(Steps.problem(List.of(START, INITIAL, EXPIRY, FINISH)).isPresent());
        assertTrue(Steps.problem(List.of(START, new Step.AwaitWorkloadCheckpoint("open", Step.CheckpointMode.LIVE_CONTROL_LANE), INITIAL, EXPIRY, RESUME, FINISH)).isPresent());
        assertTrue(Steps.problem(List.of(START, PAUSE, INITIAL, EXPIRY, RESUME, FINISH)).isEmpty());
    }
}
