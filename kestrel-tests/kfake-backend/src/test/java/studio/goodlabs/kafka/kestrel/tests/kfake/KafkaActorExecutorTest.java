// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import studio.goodlabs.kafka.kestrel.domain.scenario.OperationRequest;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.KfakeBackendProvider;
import studio.goodlabs.kafka.kestrel.adapters.kafkaactors.KafkaActorExecutor;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.RunPolicy;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end BDD acceptance, not a simulated client or report injection. Admission of the Java native executor; the gate that
 * every plan it admits is run against the real kfake sidecar and must pass on independent evidence is ManagedQualificationTest. Refused
 * plans are not run; their reasons are pinned by the pure admission tests.
 */
class KafkaActorExecutorTest {
    /** One sidecar serves every run in this class; each run opens its own session on it, so plans stay isolated without a process start apiece. */
    private static SidecarProcess sidecar;

    @BeforeAll static void startSidecar() { sidecar = new SidecarProcess(0); }

    @AfterAll static void stopSidecar() { if (sidecar != null) sidecar.close(); }

    private static void run(String id, studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario definition) throws Exception {
        try (var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).actorExecutor(new studio.goodlabs.kafka.kestrel.adapters.kafkaactors.KafkaActorExecutorProvider()).build()) {
            var target = new ExecutionTarget("kfake",Map.of("address",sidecar.address()));
            var request = ExecutionRequest.of(definition).on(target).policy(RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE)).managed(studio.goodlabs.kafka.kestrel.adapters.kafkaactors.KafkaActorExecutorProvider.REFERENCE);
            assertThat(kestrel.scenarios().preflight(request).canProceed()).isTrue();
            var result = kestrel.scenarios().run(request,Duration.ofMinutes(5));
            assertThat(result.scenario().outcome()).as("actual native workload: %s",id).isInstanceOf(ScenarioOutcome.Passed.class);
            assertThat(result.judgedEvidence()).isPresent();
            assertThat(result.report()).isPresent();
        }
    }
    /** Every admitted plan is run and judged in ManagedQualificationTest, which does so through the managed provider this executor is distributed with; running them here as well would only repeat that. */

    /**
     * Capabilities named so that losing admission of any is visible by name. Their real runs are in ManagedQualificationTest, which runs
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
    /** A manual group consumer's first OffsetFetch of a group that has never committed is Kafka's no-offset answer, so the retention plan is admitted. */
    @Test void aManualGroupConsumerOfAGroupThatNeverCommittedIsAdmitted() { assertAdmitted("consumer.group-retention-disconnected"); }

    /**
     * An authored plan, not a catalogue one: the held-InitProducerId shape (begin, queue, checkpoint while the identity response is
     * withheld) with three queued records instead of one and its own expected log. The executor must establish the identity on its
     * owned operation, send the three records in submission order when it exists, and the independent log witness judges the result.
     */
    @Test void anAuthoredPlanQueueingSeveralRecordsBesideAHeldIdentityIsSentInOrderOnceItIsReleased() throws Exception {
        var base = Catalogue.list().stream().filter(e -> e.id().equals("transaction.init-response-loss")).findFirst().orElseThrow().definition();
        var workload = base.actorPlan().orElseThrow();
        var values = List.of("first", "second", "third");
        var partition = new studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition(workload.topic(), 0);
        var queued = values.stream().map(v -> new studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Record(
                new studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Fixed(0), v)).toList();
        var authoredPlanBuilder = new studio.goodlabs.kafka.kestrel.domain.scenario.PlanBuilder();
        for (var action : workload.operations()) {
            if (action instanceof studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.QueueProduce q) {
                authoredPlanBuilder.operation(new studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.QueueProduce(q.actor(), queued));
            } else if (action instanceof studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Readback r) {
                var expectedRecords = java.util.stream.IntStream.range(0, values.size())
                        .mapToObj(i -> new studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue.ExpectedRecord(0, i, null, values.get(i))).toList();
                authoredPlanBuilder.operation(new studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Readback(r.isolation(), studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.ReadExtent.of(expectedRecords)))
                        .expecting(studio.goodlabs.kafka.kestrel.domain.scenario.Expect.readback(r.isolation(), expectedRecords));
            } else authoredPlanBuilder.operation(action);
        }
        var expectedLog = java.util.stream.IntStream.range(0, values.size()).mapToObj(i -> new studio.goodlabs.kafka.kestrel.domain.state.StateValue.LogRecord(
                i, null, values.get(i).getBytes(java.nio.charset.StandardCharsets.UTF_8))).toList();
        var authoredPlan = authoredPlanBuilder.build(workload.topic(), workload.actors());
        var assertions = new java.util.ArrayList<studio.goodlabs.kafka.kestrel.domain.assertion.Assertion>();
        for (var assertion : base.scenario().assertions()) {
            // the reads the authoredPlanBuilder plan declares are its own, not those of the plan it was derived from
            if (assertion instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadOracle) {
                assertions.add(authoredPlanBuilder.assertions(workload.topic()).reads().orElseThrow());
            } else if (assertion instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ExactLogOracle log) {
                // the three records, then the commit marker
                assertions.add(new studio.goodlabs.kafka.kestrel.domain.assertion.ExactLogOracle(log.witness(), partition, 0, values.size() + 1, expectedLog));
            } else assertions.add(assertion);
        }
        var scenario = base.scenario();
        var authored = new studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario(new studio.goodlabs.kafka.kestrel.domain.scenario.Scenario(
                "authored.deferred-identity-ordering", scenario.cluster(), scenario.requirements(), scenario.steps(), assertions, scenario.deadline()),
                new studio.goodlabs.kafka.kestrel.domain.scenario.WorkloadContract.ActorPlan(authoredPlan));
        run("authored.deferred-identity-ordering", authored);
    }

    /**
     * #455: the engine judges what the executor reports it read. The same plan, run for real against kfake, Fails when a managed executor
     * would report a record the Kafka client did not receive, and is Invalid when it reports no read at all; the real executor Passes.
     */
    private static studio.goodlabs.kafka.kestrel.api.OperationBinding altering(java.util.function.UnaryOperator<List<studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations>> change) {
        var real = new KafkaActorExecutor();
        return new studio.goodlabs.kafka.kestrel.api.OperationBinding() {
            @Override public Capabilities capabilities() { return real.capabilities(); }
            @Override public studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile clientProfile() { return real.clientProfile(); }
            @Override public java.util.Optional<String> unsupported(OperationRequest d, ExecutionTarget t) { return real.unsupported(d, t); }
            @Override public Session open(studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload plan, studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints endpoints, BindingContext context) throws Exception {
                var session = real.open(plan, endpoints, context);
                return new Session() {
                    @Override public void execute(studio.goodlabs.kafka.kestrel.domain.identity.ActionId ordinal, studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Action action) throws Exception { session.execute(ordinal, action); }
                    @Override public List<studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations> reports() { return change.apply(session.reports()); }
                    @Override public void close() { session.close(); }
                };
            }
        };
    }

    private static ScenarioOutcome outcomeWith(studio.goodlabs.kafka.kestrel.api.OperationBinding executor) throws Exception {
        var definition = Catalogue.instantiate("produce.held-head-pipeline", "7", Map.of()).definition();
        try (var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).actorExecutor(new Installed(executor)).build()) {
            var request = ExecutionRequest.of(definition).on(new ExecutionTarget("kfake", Map.of("address", sidecar.address())))
                    .policy(RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE)).managed(Installed.REF);
            return kestrel.scenarios().run(request, Duration.ofMinutes(5)).scenario().outcome();
        }
    }

    @Test void anExecutorThatReportsARecordTheClientDidNotReceiveFailsAndOneThatReportsNoReadIsInvalid() throws Exception {
        var tampered = altering(reports -> reports.stream().map(r -> r instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport reads
                ? (studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations) new studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport(reads.reads().stream()
                        .map(read -> new studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport.Read(read.action(), read.kind(), read.isolation(), read.elapsedMillis(),
                                read.records().stream().map(x -> new studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport.ObservedRecord(x.topic(), x.partition(), x.offset(), x.key(), "tampered")).toList()))
                        .toList())
                : r).toList());
        assertThat(outcomeWith(tampered)).as("a wrong record is a failed read").isInstanceOf(ScenarioOutcome.Failed.class);
        var silent = altering(reports -> reports.stream().filter(r -> !(r instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport)).toList());
        assertThat(outcomeWith(silent)).as("an omitted read is missing evidence").isInstanceOf(ScenarioOutcome.Invalid.class);
        assertThat(outcomeWith(new KafkaActorExecutor())).as("what the client actually read matches").isInstanceOf(ScenarioOutcome.Passed.class);
    }

    /** A second client with the same static instance ID fences the first, which surfaces a non-retriable FENCED_INSTANCE_ID error from its own poll thread. */
    @Test void duplicateStaticInstanceFencesTheFirstMember() { assertAdmitted("consumer.duplicate-static-fencing"); }

    private static void assertAdmitted(String id) {
        var definition = Catalogue.list().stream().filter(e -> e.id().equals(id)).findFirst().orElseThrow().definition();
        assertThat(new KafkaActorExecutor().unsupported(OperationRequest.of(definition), ExecutionTarget.of("kfake"))).isEmpty();
    }
}
