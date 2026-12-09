// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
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
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class KafkaActorExecutorTest {
    /**
     * One sidecar, registry and facade serve every plan of the class, as {@link SidecarProcess} documents ("one process serves
     * many sessions"). Nothing mutable is shared: each run opens its own backend session on the sidecar and its own actor
     * clients, and the sidecar keeps no state between sessions.
     */
    private final QualificationTimings timings = new QualificationTimings("KafkaActorExecutorTest");
    private SidecarProcess sidecar;
    private BackendRegistry registry;
    private Kestrel kestrel;

    @BeforeAll void startSharedInfrastructure() throws Exception {
        timings.phase("(class)", QualificationTimings.STARTUP, () -> {
            sidecar = new SidecarProcess(0);
            registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
            kestrel = Kestrel.builder().sharedRegistry(registry).build();
        });
    }

    @AfterAll void stopSharedInfrastructure() throws Exception {
        try {
            timings.phase("(class)", QualificationTimings.CLEANUP, () -> {
                if (kestrel != null) kestrel.close();
                if (registry != null) registry.close();
                if (sidecar != null) sidecar.close();
            });
        } finally {
            timings.flush();
        }
    }

    private void run(String id) throws Exception {
        run(id, Catalogue.list().stream().filter(e -> e.id().equals(id)).findFirst().orElseThrow().definition());
    }
    private void run(String id, studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario definition) throws Exception {
        var target = new ExecutionTarget("kfake",Map.of("address",sidecar.address()));
        var options = new RunOptions(target,RunOptions.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);
        var executor = new KafkaActorExecutor();
        timings.phase(id, QualificationTimings.VALIDATE, () -> assertThat(kestrel.scenarios().validateActors(definition,options,executor)).isEmpty());
        var result = timings.phase(id, QualificationTimings.EXECUTE, () -> kestrel.scenarios().runActors(definition,options,executor,Duration.ofMinutes(5)));
        timings.phase(id, QualificationTimings.JUDGE, () -> {
            assertThat(result.scenario().outcome()).as("actual native workload: %s",id).isInstanceOf(ScenarioOutcome.Passed.class);
            assertThat(result.judgedEvidence()).isPresent();
            assertThat(result.report()).isPresent();
        });
    }

    /** The plan ids the Java executor admits for kfake, from the executor itself so this never lags its admission. */
    static List<String> admittedPlans() {
        var executor = new KafkaActorExecutor();
        var target = ExecutionTarget.of("kfake");
        return Catalogue.list().stream()
                .filter(e -> e.actorWorkload().isPresent())
                .filter(e -> executor.unsupported(e.definition(), target).isEmpty())
                .map(Catalogue.Entry::id)
                .toList();
    }

    /**
     * Every admitted plan, judged by the backend's independent witnesses and oracles. Plans run concurrently, up to
     * {@code -Pkestrel.qualification.parallelism} at a time (see {@code junit-platform.properties}); each is its own test, so a
     * failure names its plan, and none shares a session with another.
     */
    @ParameterizedTest(name = "{0}")
    @MethodSource("admittedPlans")
    @Execution(ExecutionMode.CONCURRENT)
    void everyAdmittedPlanPasses(String id) throws Exception {
        run(id);
    }

    /**
     * The capabilities that used to have a named test of their own stay pinned by name: each is executed by
     * {@link #everyAdmittedPlanPasses} under its catalogue id, with identical assertions, so a second run of the same
     * definition would add cost and no evidence. What remains is that dropping one from admission cannot silently drop its run.
     */
    @Test void theNamedCapabilitiesAreAdmittedSoTheirRunIsNotSilentlyDropped() {
        assertThat(admittedPlans()).contains(
                "produce.held-head-pipeline", "coordinator.ordered-directory-batches", "transaction.acknowledged-abort-finality",
                // the client's own producer ID and epoch, judged against the broker trace rather than trusted
                "transaction.native-produce-identity",
                // consume-transform-produce commits output and consumed offset together; the group move recovers by reprocessing
                "transaction.classic-offset-atomicity", "transaction.group-coordinator-move-atomicity",
                // the share key carries the advertised topic UUID, placement judged by an independent witness
                "coordinator.share-partition-isolation",
                // bounded client recovery after a coordinator move
                "consumer.coordinator-move-join", "consumer.coordinator-move-sync",
                // an outstanding raw Produce killed before apply ends bounded and a successor succeeds
                "produce.inflight-backend-disconnect",
                // a withheld InitProducerId response: checkpoint, release, the queued record commits once
                "transaction.init-response-loss",
                // the probe judges what the broker did, not what the client sent
                "protocol.unknown-tag-equivalence",
                // a second client with the same static instance ID fences the first
                "consumer.duplicate-static-fencing");
    }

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

}
