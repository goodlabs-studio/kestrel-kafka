// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.KfakeBackendProvider;
import studio.goodlabs.kafka.kestrel.adapters.kafkaactors.KafkaActorExecutorProvider;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.OperationBinding;
import studio.goodlabs.kafka.kestrel.api.RunPolicy;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorReportContract;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.Arguments;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.domain.scenario.ElapsedIntervals;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;

/**
 * The consumer-bound qualification of the group recipes (#525, S7c successors, owner direction): a team's group tooling ({@link GroupClientBinding}, a publisher
 * on the Kafka client and an offset tool that speaks to the coordinator itself) is handed each recipe through the public facade, an {@link ExecutionRequest}
 * and a public {@link OperationBinding}, and performs the operations for real. The levels are separate claims and each is checked here:
 *
 * <ul>
 *   <li><b>executable</b>: the tool performs every operation of the recipe on kfake, and the plan it is handed holds no expectation;</li>
 *   <li><b>qualified</b>: the engine judges a positive run Passed on independently witnessed evidence, the same way and with the same assertions as the managed
 *       executor, and judges the negative runs Invalid (an operation the tool did not report) or Failed (a wrong answer, or an effect the broker does not show).</li>
 * </ul>
 *
 * The Go reference binding's group client is held to the same judgments over the remote surface by the equivalence fixtures ({@code RemoteBindingEquivalenceTest}).
 */
class GroupBindingWorkflowTest {
    private static final Duration BOUND = Duration.ofMinutes(3);
    private static final RunPolicy JUDGED = RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);

    private static final Catalogue.Reference OFFSET = new Catalogue.Reference(Catalogue.OFFSET, "9");
    private static final Catalogue.Reference OFFSET_MOVED = new Catalogue.Reference(Catalogue.OFFSET, "10");
    private static final Catalogue.Reference DISCOVERY = new Catalogue.Reference(Catalogue.DISCOVERY, "3");
    private static final Catalogue.Reference PARTIAL = new Catalogue.Reference(Catalogue.PARTIAL_COMMIT, "4");
    private static final List<Catalogue.Reference> RECIPES = List.of(OFFSET, OFFSET_MOVED, DISCOVERY, PARTIAL);

    private static ExecutionTarget target(SidecarProcess sidecar) { return new ExecutionTarget("kfake", Map.of("address", sidecar.address())); }

    private static List<AssertionResult> assertions(ScenarioOutcome outcome) {
        return outcome instanceof ScenarioOutcome.Passed p ? p.assertions() : outcome instanceof ScenarioOutcome.Failed f ? f.assertions() : List.of();
    }

    /** Runs one recipe with the group client of the given defect and returns the outcome the engine judged. */
    private static ScenarioOutcome bound(Kestrel kestrel, SidecarProcess sidecar, Catalogue.Reference recipe, GroupClientBinding.Defect defect) throws Exception {
        var entry = kestrel.catalogue().instantiate(recipe, Arguments.of());
        return kestrel.scenarios().run(ExecutionRequest.of(entry).on(target(sidecar)).policy(JUDGED).operations(new GroupClientBinding(defect)), BOUND).scenario().outcome();
    }

    @Test void everyGroupRecipeIsExecutableAndQualifiedByTheTeamsOwnGroupToolingWithTheVerdictAndAssertionsOfTheManagedExecutor() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).actorExecutor(new KafkaActorExecutorProvider()).build()) {
            for (var recipe : RECIPES) {
                var entry = kestrel.catalogue().instantiate(recipe, Arguments.of());
                var binding = ExecutionRequest.of(entry).on(target(sidecar)).policy(JUDGED).operations(new GroupClientBinding(GroupClientBinding.Defect.NONE));
                assertThat(kestrel.scenarios().preflight(binding).refusal()).as("the tool declares every operation of %s", recipe).isEmpty();
                var managed = kestrel.scenarios().run(ExecutionRequest.of(entry).on(target(sidecar)).policy(JUDGED).managed(KafkaActorExecutorProvider.REFERENCE), BOUND);
                assertThat(managed.scenario().outcome()).as("managed %s: %s", recipe, managed.scenario().outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
                var performed = kestrel.scenarios().run(binding, BOUND);
                assertThat(performed.scenario().outcome()).as("bound %s: %s", recipe, performed.scenario().outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
                assertThat(performed.judgedEvidence()).as("a pass rests on independently witnessed evidence: %s", recipe).isPresent();
                assertThat(assertions(performed.scenario().outcome()).stream().map(a -> a.assertion() + "=" + a.passed()).sorted().toList())
                        .as("the same assertions are judged, whoever performed the operations (%s)", recipe)
                        .isEqualTo(assertions(managed.scenario().outcome()).stream().map(a -> a.assertion() + "=" + a.passed()).sorted().toList());
            }
        }
    }

    @Test void aToolThatDoesNotReportWhatItDidIsInvalidNeverAPassWhateverTheBrokerShows() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            for (var recipe : RECIPES) {
                var outcome = bound(kestrel, sidecar, recipe, GroupClientBinding.Defect.FORGETS_TO_REPORT_EXCHANGES);
                assertThat(outcome).as("%s: %s", recipe, outcome).isInstanceOf(ScenarioOutcome.Invalid.class);
            }
        }
    }

    @Test void aWrongAnswerOrAnEffectTheBrokerDoesNotShowIsFailedOnTheEnginesOwnWitnessesNeverAPass() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            // commits another offset than it was asked to: the committed offsets the engine reads from the broker are not the recipe's
            for (var recipe : List.of(OFFSET, PARTIAL)) {
                var outcome = bound(kestrel, sidecar, recipe, GroupClientBinding.Defect.COMMITS_ANOTHER_OFFSET);
                assertThat(outcome).as("another offset, %s: %s", recipe, outcome).isInstanceOf(ScenarioOutcome.Failed.class);
            }
            // says every commit was accepted although the broker answered a timeout (or rejected a partition): the receipt is not the answer the recipe states
            for (var recipe : List.of(OFFSET, PARTIAL)) {
                var outcome = bound(kestrel, sidecar, recipe, GroupClientBinding.Defect.REPORTS_EVERY_COMMIT_AS_ACCEPTED);
                assertThat(outcome).as("every commit accepted, %s: %s", recipe, outcome).isInstanceOf(ScenarioOutcome.Failed.class);
            }
            // names another broker than the one the topology places the coordinator on
            var wrong = bound(kestrel, sidecar, DISCOVERY, GroupClientBinding.Defect.NAMES_THE_WRONG_COORDINATOR);
            assertThat(wrong).as("wrong coordinator: %s", wrong).isInstanceOf(ScenarioOutcome.Failed.class);
        }
    }

    /** The same experiment with every answer the definition states turned into the explicit statement that the answer is observed only (the receipt is still required). */
    private static PortableScenario observedOnly(PortableScenario definition) {
        var scenario = definition.scenario();
        var assertions = new ArrayList<Assertion>();
        for (var assertion : scenario.assertions())
            assertions.add(assertion instanceof ActionAnswerOracle answers
                    ? new ActionAnswerOracle(answers.answers().stream().<ActionAnswerOracle.Answer>map(a -> new ActionAnswerOracle.Observed(a.action())).toList()) : assertion);
        return new PortableScenario(new Scenario(scenario.name(), scenario.cluster(), scenario.requirements(), scenario.steps(), assertions, scenario.deadline(), scenario.compatibility(),
                scenario.variants(), scenario.premises(), scenario.resolvedFrom()), definition.workload());
    }

    @Test void anObservedOnlyDeclarationStillRequiresTheReceiptAndRefusesARunThatRemovedIt() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var entry = kestrel.catalogue().instantiate(new Catalogue.Reference(Catalogue.METADATA_ISOLATION, "3"), Arguments.of());
            var derived = observedOnly(entry.definition());
            var honest = kestrel.scenarios().run(ExecutionRequest.of(derived).on(target(sidecar)).policy(JUDGED).operations(new MetadataProbeBinding(false)), BOUND).scenario().outcome();
            assertThat(honest).as("observed only, every receipt reported: %s", honest).isInstanceOf(ScenarioOutcome.Passed.class);
            var removed = kestrel.scenarios().run(ExecutionRequest.of(derived).on(target(sidecar)).policy(JUDGED).operations(new MetadataProbeBinding(true)), BOUND).scenario().outcome();
            assertThat(removed).as("observed only, one receipt removed: %s", removed).isInstanceOf(ScenarioOutcome.Invalid.class);
        }
    }

    /** A binding that declares every kind of operation the plan holds and performs none: only what the engine will hand it is in question here, never its behaviour. */
    private record DeclaresEverything(Set<Class<? extends ActorWorkload.Action>> kinds) implements OperationBinding {
        @Override public ClientProfile clientProfile() { return ClientProfile.declared("declares-everything/1", Set.of()); }
        @Override public Capabilities capabilities() { return new Capabilities(kinds, Set.of()); }
        @Override public Session open(ActorWorkload plan, BootstrapEndpoints endpoints, BindingContext context) { throw new AssertionError("a refused plan is never opened"); }
    }

    @Test void aPlanWhoseReceiptsAreNotAdmittedOneActionAtATimeIsRefusedForABindingWithTheCodeThatNamesThem() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            int refused = 0;
            for (var listed : Catalogue.list()) {
                var entry = kestrel.catalogue().instantiate(new Catalogue.Reference(listed.id(), listed.revision()), Arguments.of());
                var plan = entry.actorWorkload().orElse(null);
                if (plan == null) continue;
                var notAdmitted = plan.operations().stream().filter(a -> !(a instanceof ActorWorkload.Checkpoint) && !ElapsedIntervals.enginePerformed(a)
                        && !ActorReportContract.admitsIncrementally(a)).toList();
                if (notAdmitted.isEmpty()) continue;
                var kinds = new java.util.HashSet<Class<? extends ActorWorkload.Action>>();
                plan.operations().forEach(a -> kinds.add(a.getClass()));
                var preflight = kestrel.scenarios().preflight(ExecutionRequest.of(entry).on(target(sidecar)).policy(JUDGED).operations(new DeclaresEverything(kinds)));
                var codes = preflight.executor().diagnostics().stream().map(d -> d.code()).toList();
                // a plan may be refused earlier for another reason (an external barrier, a receipt vocabulary); the one that names the receipts is the claim of this test
                if (codes.contains("executor.receipt-not-incremental")) refused++;
            }
            assertThat(refused).as("at least one registered plan holds a receipt that is admitted only with the whole completion, and is refused for a binding by that code").isPositive();
        }
    }
}
