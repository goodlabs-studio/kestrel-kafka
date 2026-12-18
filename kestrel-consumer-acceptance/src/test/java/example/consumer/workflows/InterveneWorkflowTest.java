// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package example.consumer.workflows;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.RunEvent;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.assertion.Comparison;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariant;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariantOracle;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorBinding;
import studio.goodlabs.kafka.kestrel.domain.scenario.Arguments;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.domain.scenario.Derivation;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;

/**
 * Workflow W4, a product intervention, from the published artifacts only. The consumer derives an experiment that has the product act at a
 * pause, binds the action its binding performs, and KESTREL invokes it once at that pause with the run's identity, records its receipt and
 * judges the effect on its own witness. An intervention that is not performed, or fails, is never a pass and never lets the run resume.
 */
@Timeout(600)
class InterveneWorkflowTest {
    private static final Catalogue.Reference LOST_RESPONSE = new Catalogue.Reference("produce.before-apply-disconnect-idempotent", "5");
    private static final Duration BOUND = Duration.ofMinutes(5);
    private static final String APPLICATION_CHECK = "the application recorded its progress when it flushed, before the pause";

    private static ExecutionTarget target(Path cache) { return new ExecutionTarget("kfake", Map.of("cache-dir", cache.toString())); }

    /** The consumer's own experiment: the catalogue one, plus its product action and the witness of its effect at the pause. */
    private static PortableScenario withTheFlushAtThePause(Kestrel kestrel, Catalogue.Entry entry) {
        var partition = new TopicPartition("orders", 0);
        // What the intervention does that a witness can see: the product commits how far it had published (one record) as its own group's offset.
        // The receipt is only a claim; this is the effect, read from the broker at the pause, and it is not a property of the log the experiment writes.
        var witness = new Step.Witness("application-check", new StateRequest(
                new StateQuery.CommittedOffsets(OrderPublisherBinding.PROGRESS_GROUP, Set.of(partition)), ConsistencyGuarantee.AT_LEAST_FRONTIER), Step.WitnessTiming.WHEN_REACHED);
        var obligation = new StateInvariantOracle(APPLICATION_CHECK, List.of(
                new StateInvariant.CommittedOffset("application-check", partition, Comparison.EXACTLY, 1)));
        return kestrel.scenarios().derive(Derivation.from(entry).renamed("order-publisher-flush-recovery").restateAll()
                .atCheckpoint("baseline", true, witness).assertThat(obligation).build());
    }

    private static final ActorBinding.Intervention FLUSH =
            new ActorBinding.Intervention("baseline", ActorBinding.Mode.EXTERNAL, OrderPublisherBinding.FLUSH_CACHE);

    private static List<String> story(List<RunEvent> events) {
        return events.stream().map(event -> event.getClass().getSimpleName()
                + (event instanceof RunEvent.InterventionRecorded recorded ? ":" + recorded.checkpoint() : "")
                + (event instanceof RunEvent.CheckpointArrived arrived ? ":" + arrived.checkpoint() : "")
                + (event instanceof RunEvent.CheckpointResumed resumed ? ":" + resumed.checkpoint() : "")).toList();
    }

    @Test
    void aProductInterventionRunsOnceAtADeclaredCheckpoint(@TempDir Path cache) throws Exception {
        try (Kestrel kestrel = Kestrel.builder().defaultTarget(target(cache)).build()) {
            var entry = kestrel.catalogue().instantiate(LOST_RESPONSE, Arguments.of("topic", "orders"));
            // --8<-- [start:intervene]
            var derived = withTheFlushAtThePause(kestrel, entry);
            var request = ExecutionRequest.of(derived).on(target(cache)).operations(new OrderPublisherBinding(true), FLUSH);
            try (var run = kestrel.scenarios().start(request)) {
                var result = run.await(BOUND);
                Kestrel.assertPassed(result.scenario());
                // --8<-- [end:intervene]
                assertThat(((ScenarioOutcome.Passed) result.scenario().outcome()).assertions()).extracting(AssertionResult::assertion)
                        .as("the effect is judged by KESTREL's own witness, not by the receipt").contains(APPLICATION_CHECK);
                var events = story(run.events().after(0));
                assertThat(events).as("invoked exactly once, then the pause, then the resume")
                        .containsSubsequence("InterventionRecorded:baseline", "CheckpointArrived:baseline", "CheckpointResumed:baseline", "Terminal")
                        .filteredOn(event -> event.startsWith("InterventionRecorded")).hasSize(1);
            }
        }
    }

    @Test
    void aFalseSuccessThatClaimsTheInterventionWithoutItsEffectFailsOnTheWitness(@TempDir Path cache) throws Exception {
        try (Kestrel kestrel = Kestrel.builder().defaultTarget(target(cache)).build()) {
            var derived = withTheFlushAtThePause(kestrel, kestrel.catalogue().instantiate(LOST_RESPONSE, Arguments.of("topic", "orders")));
            // the binding returns the receipt that equals the bound choice and performs nothing: the effect the witness reads is absent, so the verdict fails
            try (var run = kestrel.scenarios().start(ExecutionRequest.of(derived).on(target(cache))
                    .operations(Sabotaged.claimingTheInterventionWithoutItsEffect(new OrderPublisherBinding(true)), FLUSH))) {
                var outcome = run.await(BOUND).scenario().outcome();
                assertThat(outcome).as("a receipt is a claim, and a claim without its effect is never a pass").isInstanceOf(ScenarioOutcome.Failed.class);
                assertThat(((ScenarioOutcome.Failed) outcome).assertions()).filteredOn(a -> !a.passed()).extracting(AssertionResult::assertion).contains(APPLICATION_CHECK);
            }
        }
    }

    @Test
    void aFailedInterventionNeverResumesOrPasses(@TempDir Path cache) throws Exception {
        try (Kestrel kestrel = Kestrel.builder().defaultTarget(target(cache)).build()) {
            var derived = withTheFlushAtThePause(kestrel, kestrel.catalogue().instantiate(LOST_RESPONSE, Arguments.of("topic", "orders")));
            // The product fails to flush: the binding fails, which is not a pass, and the pause it was acting at is never resumed.
            try (var run = kestrel.scenarios().start(ExecutionRequest.of(derived).on(target(cache))
                    .operations(Sabotaged.failingItsIntervention(new OrderPublisherBinding(true)), FLUSH))) {
                assertThat(run.await(BOUND).scenario().outcome()).isInstanceOf(ScenarioOutcome.InfrastructureError.class);
                assertThat(story(run.events().after(0))).doesNotContain("CheckpointArrived:baseline", "CheckpointResumed:baseline", "InterventionRecorded:baseline");
            }
            // The product does not perform it, and says nothing: an omitted receipt is Invalid, and again the pause is never reached.
            try (var run = kestrel.scenarios().start(ExecutionRequest.of(derived).on(target(cache))
                    .operations(Sabotaged.performingNoIntervention(new OrderPublisherBinding(true)), FLUSH))) {
                assertThat(run.await(BOUND).scenario().outcome()).isInstanceOf(ScenarioOutcome.Invalid.class);
                assertThat(story(run.events().after(0))).doesNotContain("CheckpointResumed:baseline", "InterventionRecorded:baseline");
            }
        }
    }

    @Test
    void anInterventionTheBindingDoesNotDeclareIsRefusedBeforeAnythingIsProvisioned(@TempDir Path cache) throws Exception {
        try (Kestrel kestrel = Kestrel.builder().defaultTarget(target(cache)).build()) {
            var derived = withTheFlushAtThePause(kestrel, kestrel.catalogue().instantiate(LOST_RESPONSE, Arguments.of("topic", "orders")));
            var request = ExecutionRequest.of(derived).on(target(cache)).operations(Sabotaged.withoutInterventions(new OrderPublisherBinding(true)), FLUSH);
            var preflight = kestrel.scenarios().preflight(request);
            assertThat(preflight.refusalOutcome()).containsInstanceOf(ScenarioOutcome.Unsupported.class);
            assertThat(preflight.executor().diagnostics()).extracting(diagnostic -> diagnostic.code()).containsExactly("executor.interventions-unsupported");
            // No choice at all for a declared checkpoint is a mismatch with the definition, not a silent default.
            var unchosen = kestrel.scenarios().preflight(ExecutionRequest.of(derived).on(target(cache)).operations(new OrderPublisherBinding(true)));
            assertThat(unchosen.refusalOutcome()).containsInstanceOf(ScenarioOutcome.Invalid.class);
            assertThat(unchosen.binding().diagnostics()).extracting(diagnostic -> diagnostic.code()).containsExactly("binding.interventions-mismatch");
        }
    }
}
