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
import studio.goodlabs.kafka.kestrel.api.RunPolicy;
import studio.goodlabs.kafka.kestrel.api.ScenarioBuilder;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.assertion.LogValuesOracle;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.identity.TopicRef;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorReadAdmission;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.domain.scenario.ClientOperationAdmission;
import studio.goodlabs.kafka.kestrel.domain.scenario.Expect;
import studio.goodlabs.kafka.kestrel.domain.scenario.PlanBuilder;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import org.junit.jupiter.api.Tag;

/**
 * The extensibility fixture "add a second topic and an independent consumer" of the operation and evidence algebra, executable (#525, S17, algebra
 * fixture 2), against a real kfake sidecar and the managed executor. It is authored with the public abstractions only: the cluster declares a
 * second topic, the producer's second send addresses it with a {@code TopicRef}, an independent reader per topic (a fresh client of its own, in no group with the
 * producer) reads each topic, and every piece of evidence is per topic: the receipt of each send, the log of each topic read by KESTREL's
 * own witness, and each independent reader's readback of its topic. No type of the core and no field of the wire is specific to it.
 */
@Tag("slice:S17")
class ManagedMultiTopicTest {
    private static final TopicPartition ORDERS = new TopicPartition("orders", 0);
    private static final TopicPartition AUDIT = new TopicPartition("audit", 0);
    private static SidecarProcess sidecar;

    @BeforeAll static void startSidecar() { sidecar = new SidecarProcess(0); }

    @AfterAll static void stopSidecar() { if (sidecar != null) sidecar.close(); }

    private static ActorWorkload.Record record(String value) { return new ActorWorkload.Record(new ActorWorkload.Fixed(0), value); }

    /** One producer writes {@code o-1} to the primary topic and {@code a-1} to {@code second}; an independent consumer reads both. */
    private static PortableScenario experiment(TopicRef second, String auditLogExpects, boolean consumer) {
        var plan = new PlanBuilder();
        plan.operation("open-p", new ActorWorkload.Open("p"));
        plan.operation("send-orders", new ActorWorkload.Produce("p", List.of(record("o-1")), 30_000, TopicRef.primary()));
        plan.operation("send-audit", new ActorWorkload.Produce("p", List.of(record("a-1")), 30_000, second));
        plan.operation("close-p", new ActorWorkload.Close("p"));
        if (consumer) {
            // one independent reader per topic: each is a fresh native client of its own, in no group with the producer or with the other reader
            // what each read must return is the definition's statement, stated beside the read
            plan.operation("read-orders", new ActorWorkload.ReadTopics(ReadIsolation.READ_UNCOMMITTED,
                    List.of(new ActorWorkload.TopicRead("orders", List.of(new ActorWorkload.ReadExtent(0, 1)))), 30_000))
                    .expecting(Expect.topics(ReadIsolation.READ_UNCOMMITTED, List.of(new studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadOracle.TopicPrefix("orders",
                            List.of(new studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadOracle.ExpectedRecord(0, 0, null, "o-1"))))));
            plan.operation("read-audit", new ActorWorkload.ReadTopics(ReadIsolation.READ_UNCOMMITTED,
                    List.of(new ActorWorkload.TopicRead("audit", List.of(new ActorWorkload.ReadExtent(0, 1)))), 30_000))
                    .expecting(Expect.topics(ReadIsolation.READ_UNCOMMITTED, List.of(new studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadOracle.TopicPrefix("audit",
                            List.of(new studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadOracle.ExpectedRecord(0, 0, null, "a-1"))))));
        }
        var workload = plan.build("orders", List.of(ActorWorkload.Actor.producer("p", 1)));
        var assertions = new java.util.ArrayList<studio.goodlabs.kafka.kestrel.domain.assertion.Assertion>();
        assertions.add(ClientOperationAdmission.oracle(workload).orElseThrow());
        plan.assertions("orders").reads().ifPresent(assertions::add);
        assertions.add(new LogValuesOracle("orders-log", ORDERS, List.of("o-1"), Set.of()));
        assertions.add(new LogValuesOracle("audit-log", AUDIT, List.of(auditLogExpects), Set.of()));
        var witness = ReadIsolation.READ_UNCOMMITTED;
        return ScenarioBuilder.named("authored.second-topic-independent-consumer")
                .cluster(new ClusterSpecification(1, List.of(new TopicSpec("orders", 1), new TopicSpec("audit", 1)), KafkaTarget.of(3, 7)))
                .steps(new Step.StartWorkload(), new Step.AwaitWorkload(),
                        Step.Witness.of("orders-log", new StateQuery.LogRead(ORDERS, 16, witness), Step.WitnessTiming.AFTER_WORKLOAD).step(),
                        Step.Witness.of("audit-log", new StateQuery.LogRead(AUDIT, 16, witness), Step.WitnessTiming.AFTER_WORKLOAD).step())
                .assertions(assertions.toArray(studio.goodlabs.kafka.kestrel.domain.assertion.Assertion[]::new))
                .deadline(Duration.ofMinutes(5))
                .buildPortable(workload);
    }

    private static ScenarioOutcome run(PortableScenario definition) throws Exception {
        try (var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).actorExecutor(new KafkaActorExecutorProvider()).build()) {
            var request = ExecutionRequest.of(definition).on(new ExecutionTarget("kfake", Map.of("address", sidecar.address())))
                    .policy(RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE)).managed(KafkaActorExecutorProvider.REFERENCE);
            assertThat(kestrel.scenarios().preflight(request).canProceed()).isTrue();
            return kestrel.scenarios().run(request, Duration.ofMinutes(5)).scenario().outcome();
        }
    }

    private static String failedAssertions(ScenarioOutcome outcome) {
        return ((ScenarioOutcome.Failed) outcome).assertions().stream().filter(x -> !x.passed()).map(x -> x.assertion() + ": " + x.detail()).toList().toString();
    }

    @Test void oneProducerTwoTopicsAndAnIndependentConsumerPassWithEvidenceOfEachTopic() throws Exception {
        var outcome = run(experiment(TopicRef.named("audit"), "a-1", true));
        assertThat(outcome).as("%s", outcome).isInstanceOf(ScenarioOutcome.Passed.class);
        var judged = ((ScenarioOutcome.Passed) outcome).assertions().stream().map(x -> x.assertion()).toList();
        // the evidence is per topic: one log witness and one readback prefix for each of the two topics
        assertThat(judged).contains("complete log values at orders-log", "complete log values at audit-log", "required client operation outcomes");
    }

    /** Negative control: the same experiment whose second send is addressed to the primary topic puts the record where the audit witness does not look. */
    @Test void aSendAddressedToTheWrongTopicIsCaughtByTheIndependentEvidenceOfTheTopicItShouldHaveReached() throws Exception {
        var outcome = run(experiment(TopicRef.primary(), "a-1", false));
        assertThat(outcome).as("%s", outcome).isInstanceOf(ScenarioOutcome.Failed.class);
        assertThat(failedAssertions(outcome)).contains("complete log values at audit-log");
    }

    /** Negative control: the evidence of one topic does not stand in for the other's; a wrong expectation of one fails on that topic alone. */
    @Test void evidenceOfOneTopicNeverStandsInForTheOther() throws Exception {
        var outcome = run(experiment(TopicRef.named("audit"), "a-2", true));
        assertThat(outcome).as("%s", outcome).isInstanceOf(ScenarioOutcome.Failed.class);
        assertThat(failedAssertions(outcome)).contains("complete log values at audit-log").doesNotContain("complete log values at orders-log");
    }
}
