// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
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
 * the pure coverage inventory.
 */
class KafkaActorExecutorTest {
    private static void run(String id) throws Exception {
        var definition = Catalogue.list().stream().filter(e -> e.id().equals(id)).findFirst().orElseThrow().definition();
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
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
                .map(e -> DynamicTest.dynamicTest(e.id(), () -> run(e.id())));
    }

    /** The first admitted capabilities remain named, so a regression in any of them is visible by name. */
    @Test void heldHeadPipelineIsAdmitted() { assertAdmitted("produce.held-head-pipeline"); }
    @Test void exactWireCoordinatorDirectoryBatchesIsAdmitted() { assertAdmitted("coordinator.ordered-directory-batches"); }
    @Test void nativeTransactionCommitIsAdmitted() { assertAdmitted("transaction.acknowledged-abort-finality"); }
    /** The client's own producer ID and epoch are read from the pinned client and judged against the broker trace, not trusted. */
    @Test void nativeProducerIdentityIsJudgedAgainstTheBrokerTrace() throws Exception { run("transaction.native-produce-identity"); }
    /** A consume-transform-produce session commits its output and the consumed offset together; the group move recovers by reprocessing. */
    @Test void classicConsumeTransformProduceCommitsOutputAndOffsetTogether() throws Exception { run("transaction.classic-offset-atomicity"); }
    @Test void groupTransactionSurvivesACoordinatorMoveOnItsOffsetCommit() throws Exception { run("transaction.group-coordinator-move-atomicity"); }
    /** The share key carries the topic UUID the broker advertised; placement is judged by an independent witness and the request trace. */
    @Test void shareCoordinatorLookupUsesTheAdvertisedTopicIdAndIsJudgedByPlacement() throws Exception { run("coordinator.share-partition-isolation"); }
    /** Bounded client recovery after a coordinator move: the wire traffic must stay inside the plan's declared request counts and error sets. */
    @Test void joinRecoversAfterACoordinatorMove() throws Exception { run("consumer.coordinator-move-join"); }
    @Test void syncRecoversAfterACoordinatorMove() throws Exception { run("consumer.coordinator-move-sync"); }
    /** An outstanding raw Produce whose connection the broker kills before applying it ends within its bound, and a successor succeeds. */
    @Test void rawProduceKilledBeforeApplyEndsBoundedAndASuccessorSucceeds() throws Exception { run("produce.inflight-backend-disconnect"); }
    /** A native transactional producer whose InitProducerId response is withheld: the actor reaches its checkpoint, the hold is released, and the queued record commits once. */
    @Test void nativeIdentityIsEstablishedWhileItsResponseIsHeld() throws Exception { run("transaction.init-response-loss"); }
    /** A second client with the same static instance ID fences the first, which surfaces a non-retriable FENCED_INSTANCE_ID error from its own poll thread. */
    @Test void anUnknownBodyTagDoesNotChangeTheOrderedErrorsOfTheProbedExchanges() throws Exception { run("protocol.unknown-tag-equivalence"); }

    @Test void duplicateStaticInstanceFencesTheFirstMember() throws Exception { run("consumer.duplicate-static-fencing"); }

    private static void assertAdmitted(String id) {
        var definition = Catalogue.list().stream().filter(e -> e.id().equals(id)).findFirst().orElseThrow().definition();
        assertThat(new KafkaActorExecutor().unsupported(definition, ExecutionTarget.of("kfake"))).isEmpty();
    }
}
