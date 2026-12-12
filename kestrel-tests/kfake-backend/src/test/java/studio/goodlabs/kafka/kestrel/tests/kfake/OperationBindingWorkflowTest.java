// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashSet;
import java.util.regex.Pattern;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.KfakeBackendProvider;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.OperationBinding;
import studio.goodlabs.kafka.kestrel.api.Preflight;
import studio.goodlabs.kafka.kestrel.api.RunPolicy;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.Arguments;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;

/**
 * "Bind my implementation" through the public API against the real kfake sidecar (#525 S7, workflow W2): one product binding with no
 * knowledge of any recipe serves several catalogue experiments, which KESTREL selects and sequences, and each is judged on the broker's
 * own evidence. The binding never switches on a catalogue identity, a checkpoint name or an expected value, so what differs between runs
 * is the experiment, not the binding.
 */
class OperationBindingWorkflowTest {
    private static final Duration BOUND = Duration.ofMinutes(3);
    private static final RunPolicy JUDGED = RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);

    /** The experiments the order publisher can perform with the operations it declares, and passes. */
    private static final List<Catalogue.Reference> PASSING = List.of(
            new Catalogue.Reference("produce.before-apply-disconnect-idempotent", "2"),
            new Catalogue.Reference("produce.held-head-pipeline", "2"),
            new Catalogue.Reference("produce.unknown-producer-recovery", "1"),
            new Catalogue.Reference("produce.existing-client-leader-move", "2"));

    /** The same publisher, performing experiments that demand something it does not do: it is idempotent, and does not compress. */
    private static final List<Catalogue.Reference> DEMANDING = List.of(
            new Catalogue.Reference("produce.before-apply-disconnect-plain", "2"),
            new Catalogue.Reference("produce.compressed-leader-roll-gzip", "2"));

    /** Wraps a binding to say what KESTREL handed it. It adds nothing and decides nothing. */
    private static final class Observed implements OperationBinding {
        final OperationBinding delegate;
        final List<ActorWorkload.Action> handed = new CopyOnWriteArrayList<>();

        Observed(OperationBinding delegate) { this.delegate = delegate; }

        @Override public ClientProfile clientProfile() { return delegate.clientProfile(); }
        @Override public Capabilities capabilities() { return delegate.capabilities(); }
        @Override public Session open(ActorWorkload plan, BootstrapEndpoints endpoints, BindingContext context) throws Exception {
            var session = delegate.open(plan, endpoints, context);
            return new Session() {
                @Override public void execute(ActionId id, ActorWorkload.Action inputs) throws Exception { handed.add(inputs); session.execute(id, inputs); }
                @Override public InterventionReceipt intervene(InterventionContext context) throws Exception { return session.intervene(context); }
                @Override public List<WorkloadObservations> reports() { return session.reports(); }
                @Override public void close() { session.close(); }
            };
        }
    }

    private static ExecutionTarget target(SidecarProcess sidecar) { return new ExecutionTarget("kfake", Map.of("address", sidecar.address())); }

    @Test void oneBindingWithNoRecipeKnowledgeIsJudgedOnEveryExperimentTheEngineSelects() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var judged = new ArrayList<String>();
            for (var reference : PASSING) {
                var entry = kestrel.catalogue().instantiate(reference, Arguments.of());
                var binding = new Observed(new OrderPublisherBinding(true));
                var request = ExecutionRequest.of(entry).on(target(sidecar)).policy(JUDGED).operations(binding);
                assertThat(kestrel.scenarios().preflight(request).refusal()).as("preflight of %s", reference.id()).isEmpty();
                var result = kestrel.scenarios().run(request, BOUND);
                assertThat(result.scenario().outcome()).as("%s", reference.id()).isInstanceOf(ScenarioOutcome.Passed.class);
                assertThat(result.judgedEvidence()).as("%s rests on independently witnessed evidence", reference.id()).isPresent();
                // Inputs only: a binding is told to read and never what the experiment expects to find.
                assertThat(binding.handed).filteredOn(ActorWorkload.Readback.class::isInstance).allSatisfy(read ->
                        assertThat(((ActorWorkload.Readback) read).records()).as("%s: expectation handed to the binding", reference.id()).isEmpty());
                judged.add(reference.id());
            }
            // Distinct experiments, one binding: what was sequenced came from the engine's plan, not from the binding.
            assertThat(judged).hasSize(PASSING.size()).doesNotHaveDuplicates();
        }
    }

    @Test void theSameBindingFailsAnExperimentThatDemandsWhatTheProductDoesNotDoOnKestrelsOwnWitnesses() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            for (var reference : DEMANDING) {
                var entry = kestrel.catalogue().instantiate(reference, Arguments.of());
                var result = kestrel.scenarios().run(ExecutionRequest.of(entry).on(target(sidecar)).policy(JUDGED).operations(new OrderPublisherBinding(true)), BOUND);
                var outcome = result.scenario().outcome();
                assertThat(outcome).as("%s", reference.id()).isInstanceOf(ScenarioOutcome.Failed.class);
                assertThat(((ScenarioOutcome.Failed) outcome).assertions()).filteredOn(a -> !a.passed()).extracting(AssertionResult::assertion)
                        .as("%s fails on an oracle that judges the broker's record of the product's traffic", reference.id()).isNotEmpty();
            }
        }
    }

    @Test void anExperimentNeedingOperationsTheBindingDoesNotPerformIsUnsupportedAtPreflightWithNothingProvisioned() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            // A transaction experiment: the publisher declares no transaction operation, so the plan is refused before a cluster exists.
            var entry = kestrel.catalogue().instantiate(new Catalogue.Reference("transaction.end-commit-response-loss", "2"), Arguments.of());
            var request = ExecutionRequest.of(entry).on(target(sidecar)).operations(new OrderPublisherBinding(true));
            var preflight = kestrel.scenarios().preflight(request, Preflight.Depth.STRUCTURAL);
            var refusal = (ScenarioOutcome.Unsupported) preflight.refusal().orElseThrow();
            assertThat(refusal.stage()).isEqualTo(UnsupportedStage.PREFLIGHT);
            assertThat(preflight.executor().status()).isEqualTo(Preflight.Status.REFUSED);
            assertThat(preflight.executor().diagnostics().get(0).message()).contains("BeginTransaction", "EndTransaction");
            var outcome = kestrel.scenarios().run(request, BOUND).scenario().outcome();
            assertThat(outcome).isInstanceOf(ScenarioOutcome.Unsupported.class);
            assertThat(((ScenarioOutcome.Unsupported) outcome).stage()).isEqualTo(UnsupportedStage.PREFLIGHT);
        }
    }

    @Test void theBindingDeclaresOnlyWhatItPerformsSoADefinitionItCannotBeHandedIsNeverRun() {
        var capabilities = new OrderPublisherBinding(true).capabilities();
        assertThat(capabilities.operations()).extracting(Class::getSimpleName).containsExactlyInAnyOrder("Open", "Close", "Produce", "QueueProduce", "AwaitAcks",
                "NoAcks", "Readback", "Metadata");
        assertThat(capabilities.interventions()).isEqualTo(Set.of(OrderPublisherBinding.FLUSH_CACHE));
    }

    /**
     * The evidence that the binding is not a recipe interpreter, besides that it serves different experiments: none of the string literals of its
     * source is a catalogue id, a checkpoint name or a record value of any catalogue entry. (What it cannot do, it does not declare.)
     */
    @Test void theBindingSourceNamesNoCatalogueEntryCheckpointOrRecordValue() throws Exception {
        var source = Files.readString(Path.of("src/test/java/studio/goodlabs/kafka/kestrel/tests/kfake/OrderPublisherBinding.java"));
        var literals = new HashSet<String>();
        var quoted = Pattern.compile("\"((?:[^\"\\\\]|\\\\.)*)\"").matcher(source);
        while (quoted.find()) literals.add(quoted.group(1));
        var recipe = new HashSet<String>();
        for (var entry : Catalogue.list()) {
            recipe.add(entry.id());
            entry.phases().forEach(phase -> { if (!phase.checkpoint().isEmpty()) recipe.add(phase.checkpoint()); });
            entry.actorWorkload().ifPresent(plan -> {
                recipe.addAll(plan.checkpoints());
                for (var action : plan.operations()) {
                    if (action instanceof ActorWorkload.Produce produce) produce.records().forEach(record -> recipe.add(record.value()));
                    if (action instanceof ActorWorkload.QueueProduce queue) queue.records().forEach(record -> recipe.add(record.value()));
                }
            });
        }
        recipe.remove("");
        assertThat(literals).isNotEmpty().doesNotContainAnyElementsOf(recipe);
    }
}
