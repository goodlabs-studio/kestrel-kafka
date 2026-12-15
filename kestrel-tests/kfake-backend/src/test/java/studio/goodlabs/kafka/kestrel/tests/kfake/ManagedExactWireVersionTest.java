// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.KfakeBackendProvider;
import studio.goodlabs.kafka.kestrel.adapters.kafkaactors.KafkaActorExecutorProvider;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.Preflight;
import studio.goodlabs.kafka.kestrel.api.RunPolicy;
import studio.goodlabs.kafka.kestrel.api.ScenarioBuilder;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.assertion.LogValuesOracle;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWireAdmission;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.Expect;
import studio.goodlabs.kafka.kestrel.domain.scenario.ExactWireVersions;
import studio.goodlabs.kafka.kestrel.domain.scenario.PlanBuilder;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import org.junit.jupiter.api.Tag;

/**
 * The extensibility fixture "change a Kafka-version-specific exact-wire operation" of the operation and evidence algebra, executable
 * (#525, S20, algebra fixture 6), against a real kfake sidecar and the managed executor. It is authored with the public abstractions
 * only: the experiment exchanges one exact Produce, and the version of that Produce is the only thing that differs between the
 * experiments. No type of the core and no field of the wire is specific to it: the version the target must support is derived from the
 * action and judged at preflight against what the target presents, and a target without it ends the run inapplicable, never at another version.
 */
@Tag("slice:S20")
class ManagedExactWireVersionTest {
    private static final TopicPartition ORDERS = new TopicPartition("orders", 0);
    private static SidecarProcess sidecar;

    @BeforeAll static void startSidecar() { sidecar = new SidecarProcess(0); }

    @AfterAll static void stopSidecar() { if (sidecar != null) sidecar.close(); }

    /** One exact Produce of {@code v} at {@code version} to the leader of partition 0, on a target of the given Kafka release. */
    private static PortableScenario experiment(int version, int major, int minor) {
        var plan = new PlanBuilder();
        plan.operation("open-raw", new ActorWorkload.Open("raw"));
        plan.operation("connect-raw", new ActorWorkload.WireConnect("raw", 0, 20_000));
        plan.operation("wire-produce", new ActorWorkload.WireProduce("raw", 0, version, "v", 20_000)).expecting(Expect.wireError(studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport.Kind.PRODUCE, 0));
        plan.operation("close-raw", new ActorWorkload.Close("raw"));
        var workload = plan.build("orders", List.of(ActorWorkload.Actor.wire("raw")));
        return ScenarioBuilder.named("authored.exact-wire-version")
                .cluster(new ClusterSpecification(1, List.of(new TopicSpec("orders", 1)), KafkaTarget.of(major, minor)))
                .steps(new Step.StartWorkload(), new Step.AwaitWorkload(),
                        Step.Witness.of("orders-log", new StateQuery.LogRead(ORDERS, 16, ReadIsolation.READ_UNCOMMITTED), Step.WitnessTiming.AFTER_WORKLOAD).step())
                .assertions(plan.assertions("orders").wire().orElseThrow(), new LogValuesOracle("orders-log", ORDERS, List.of("v"), Set.of()))
                .deadline(Duration.ofMinutes(5))
                .buildPortable(workload);
    }

    private record Ended(ScenarioOutcome outcome, boolean preflightRefused) {}

    private static Ended run(PortableScenario definition) throws Exception {
        try (var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).actorExecutor(new KafkaActorExecutorProvider()).build()) {
            var request = ExecutionRequest.of(definition).on(new ExecutionTarget("kfake", Map.of("address", sidecar.address())))
                    .policy(RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE)).managed(KafkaActorExecutorProvider.REFERENCE);
            boolean refused = kestrel.scenarios().preflight(request, Preflight.Depth.TARGET).refusal().isPresent();
            return new Ended(kestrel.scenarios().run(request, Duration.ofMinutes(5)).scenario().outcome(), refused);
        }
    }

    @Test void theVersionTheActionStatesIsTheVersionTheTargetIsAskedAbout() {
        var versions = experiment(10, 3, 7).scenario().compatibility().exactWire();
        assertThat(versions).hasSize(1);
        assertThat(versions.get(0).toString()).contains("Produce").contains("10..10");
        assertThat(versions).isEqualTo(ExactWireVersions.of(experiment(10, 3, 7).workload().actorPlan().orElseThrow()));
    }

    @Test void theSameExperimentRunsAtTheVersionTheTargetSupportsAndTheVersionItAddsIsTheOnlyDifference() throws Exception {
        var v7 = run(experiment(7, 3, 7));
        assertThat(v7.outcome()).as("%s", v7.outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
        assertThat(v7.preflightRefused()).isFalse();
        var v10 = run(experiment(10, 3, 7));
        assertThat(v10.outcome()).as("%s", v10.outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
        assertThat(v10.preflightRefused()).isFalse();
    }

    /** Negative control: a target whose release predates the version is inapplicable at preflight, and the older version of the same experiment still runs there. */
    @Test void aTargetThatLacksTheVersionIsInapplicableAtPreflightAndNeverRunsAnotherVersionInItsPlace() throws Exception {
        var lacking = run(experiment(10, 3, 6));
        assertThat(lacking.preflightRefused()).as("the refusal is a preflight answer, before anything is provisioned").isTrue();
        assertThat(lacking.outcome()).as("%s", lacking.outcome()).isInstanceOfSatisfying(ScenarioOutcome.Inapplicable.class,
                inapplicable -> assertThat(inapplicable.detail()).contains("Produce").contains("10"));
        var older = run(experiment(7, 3, 6));
        assertThat(older.outcome()).as("%s", older.outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
    }

    /** Negative control: a version no release has is never run at some other version. */
    @Test void aVersionNoReleaseHasIsInapplicableOnEveryTarget() throws Exception {
        var nowhere = run(experiment(99, 3, 7));
        assertThat(nowhere.preflightRefused()).isTrue();
        assertThat(nowhere.outcome()).as("%s", nowhere.outcome()).isInstanceOf(ScenarioOutcome.Inapplicable.class);
    }
}
