// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
import studio.goodlabs.kafka.kestrel.adapters.grpc.KfakeBackendProvider;
import studio.goodlabs.kafka.kestrel.adapters.kafkaactors.KafkaActorExecutor;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.RunOptions;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end BDD acceptance, not a simulated client or report injection. The gate for executor admission: every plan
 * the Java native executor admits is run here against the real kfake sidecar and must pass on independent evidence, so
 * a plan cannot be advertised as executable without a real run. Refused plans are not run; their reasons are pinned by
 * the pure admission tests.
 */
class KafkaActorExecutorTest {
    /** One sidecar serves every run in this class; each run opens its own session on it, so plans stay isolated without a process start apiece. */
    private static SidecarProcess sidecar;

    @BeforeAll static void startSidecar() { sidecar = new SidecarProcess(0); }

    @AfterAll static void stopSidecar() { if (sidecar != null) sidecar.close(); }

    private static void run(String id) throws Exception {
        run(id, Catalogue.list().stream().filter(e -> e.id().equals(id)).findFirst().orElseThrow().definition());
    }
    private static void run(String id, studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario definition) throws Exception {
        try (var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var target = new ExecutionTarget("kfake",Map.of("address",sidecar.address()));
            var options = new RunOptions(target,RunOptions.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);
            var executor = new KafkaActorExecutor();
            assertThat(kestrel.scenarios().validateActors(definition,options,executor)).isEmpty();
            var result = kestrel.scenarios().runActors(definition,options,executor,Duration.ofMinutes(5));
            assertThat(result.scenario().outcome()).as("actual native workload: %s",id).isInstanceOf(ScenarioOutcome.Passed.class);
            assertThat(result.judgedEvidence()).isPresent();
            assertThat(result.report()).isPresent();
        }
    }
    /** Every admitted plan, judged by the backend's independent witnesses and oracles. */
    @TestFactory Stream<DynamicTest> everyAdmittedPlanPasses() {
        var executor = new KafkaActorExecutor();
        var target = ExecutionTarget.of("kfake");
        return Catalogue.list().stream()
                .filter(e -> e.actorWorkload().isPresent())
                .filter(e -> executor.unsupported(e.definition(), target).isEmpty())
                .map(e -> DynamicTest.dynamicTest(e.id() + "@" + e.revision(), () -> run(e.id(), e.definition())));
    }

    /**
     * Capabilities named so that losing admission of any is visible by name. Their real runs are in everyAdmittedPlanPasses, which runs
     * every admitted plan once; running them again here would only repeat that.*/
    @Test void heldHeadPipelineIsAdmitted() { assertAdmitted("produce.held-head-pipeline"); }
    @Test void exactWireCoordinatorDirectoryBatchesIsAdmitted() { assertAdmitted("coordinator.ordered-directory-batches"); }
    @Test void nativeTransactionCommitIsAdmitted() { assertAdmitted("transaction.acknowledged-abort-finality"); }
    /** The client's own producer ID and epoch are read from the pinned client and judged against the broker trace, not trusted. */
    @Test void nativeProducerIdentityIsJudgedAgainstTheBrokerTrace() { assertAdmitted("transaction.native-produce-identity"); }
    /** A consume-transform-produce session commits its output and the consumed offset together; the group move recovers by reprocessing. */
    @Test void classicConsumeTransformProduceCommitsOutputAndOffsetTogether() { assertAdmitted("transaction.classic-offset-atomicity"); }
    @Test void groupTransactionSurvivesACoordinatorMoveOnItsOffsetCommit() { assertAdmitted("transaction.group-coordinator-move-atomicity"); }
    /** The share key carries the topic UUID the broker advertised; placement is judged by an independent witness and the request trace. */
    @Test void shareCoordinatorLookupUsesTheAdvertisedTopicIdAndIsJudgedByPlacement() { assertAdmitted("coordinator.share-partition-isolation"); }
    /** Bounded client recovery after a coordinator move: the wire traffic must stay inside the plan's declared request counts and error sets. */
    @Test void joinRecoversAfterACoordinatorMove() { assertAdmitted("consumer.coordinator-move-join"); }
    @Test void syncRecoversAfterACoordinatorMove() { assertAdmitted("consumer.coordinator-move-sync"); }
    /** An outstanding raw Produce whose connection the broker kills before applying it ends within its bound, and a successor succeeds. */
    @Test void rawProduceKilledBeforeApplyEndsBoundedAndASuccessorSucceeds() { assertAdmitted("produce.inflight-backend-disconnect"); }
    /** A native transactional producer whose InitProducerId response is withheld: the actor reaches its checkpoint, the hold is released, and the queued record commits once. */
    @Test void nativeIdentityIsEstablishedWhileItsResponseIsHeld() { assertAdmitted("transaction.init-response-loss"); }
    /** The same exchange with and without an unknown body tag produces the same ordered errors: the probe judges what the broker did, not what the client sent. */
    @Test void anUnknownBodyTagDoesNotChangeTheOrderedErrorsOfTheProbedExchanges() { assertAdmitted("protocol.unknown-tag-equivalence"); }

    /**
     * An authored plan, not a catalogue one: the held-InitProducerId shape (begin, queue, checkpoint while the identity response is
     * withheld) with three queued records instead of one and its own expected log. The executor must establish the identity on its
     * owned operation, send the three records in submission order when it exists, and the independent log witness judges the result.
     */
    @Test void anAuthoredPlanQueueingSeveralRecordsBesideAHeldIdentityIsSentInOrderOnceItIsReleased() throws Exception {
        var base = Catalogue.list().stream().filter(e -> e.id().equals("transaction.init-response-loss")).findFirst().orElseThrow().definition();
        var workload = base.actorWorkload().orElseThrow();
        var values = List.of("first", "second", "third");
        var partition = new studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition(workload.topic(), 0);
        var queued = values.stream().map(v -> new studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Record(
                new studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Fixed(0), v)).toList();
        var actions = new java.util.ArrayList<studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Action>();
        for (var action : workload.actions()) {
            if (action instanceof studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.QueueProduce q) {
                actions.add(new studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.QueueProduce(q.actor(), queued));
            } else if (action instanceof studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Readback r) {
                actions.add(new studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Readback(r.isolation(), java.util.stream.IntStream.range(0, values.size())
                        .mapToObj(i -> new studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue.ExpectedRecord(0, i, null, values.get(i))).toList()));
            } else actions.add(action);
        }
        var expectedLog = java.util.stream.IntStream.range(0, values.size()).mapToObj(i -> new studio.goodlabs.kafka.kestrel.domain.state.StateValue.LogRecord(
                i, null, values.get(i).getBytes(java.nio.charset.StandardCharsets.UTF_8))).toList();
        var assertions = new java.util.ArrayList<studio.goodlabs.kafka.kestrel.domain.assertion.Assertion>();
        for (var assertion : base.scenario().assertions()) {
            if (assertion instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ExactLogOracle log) {
                // the three records, then the commit marker
                assertions.add(new studio.goodlabs.kafka.kestrel.domain.assertion.ExactLogOracle(log.witness(), partition, 0, values.size() + 1, expectedLog));
            } else assertions.add(assertion);
        }
        var scenario = base.scenario();
        var authored = new studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario(new studio.goodlabs.kafka.kestrel.domain.scenario.Scenario(
                "authored.deferred-identity-ordering", scenario.cluster(), scenario.requirements(), scenario.steps(), assertions, scenario.deadline()),
                true, java.util.Optional.of(new studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload(workload.topic(), workload.actors(), actions)));
        run("authored.deferred-identity-ordering", authored);
    }

    /** A second client with the same static instance ID fences the first, which surfaces a non-retriable FENCED_INSTANCE_ID error from its own poll thread. */
    @Test void duplicateStaticInstanceFencesTheFirstMember() { assertAdmitted("consumer.duplicate-static-fencing"); }

    private static void assertAdmitted(String id) {
        var definition = Catalogue.list().stream().filter(e -> e.id().equals(id)).findFirst().orElseThrow().definition();
        assertThat(new KafkaActorExecutor().unsupported(definition, ExecutionTarget.of("kfake"))).isEmpty();
    }
}
