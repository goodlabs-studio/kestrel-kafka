// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.KfakeBackendProvider;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.OperationBinding;
import studio.goodlabs.kafka.kestrel.api.RunPolicy;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorBinding;
import studio.goodlabs.kafka.kestrel.domain.scenario.Arguments;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;

/**
 * The consumer application that performs the topic incarnation recipe on the Java surface (#525, S24c): an exact Metadata that names the topic's identity, the Fetch addressed by that
 * identity (v13, with the extent it reports), the native offset lookup and the identity pointer the application keeps at each checkpoint (the product action the plan declares as an
 * intervention). The Go reference binding is held to the same judgments over the remote surface by {@code workflow_topic_incarnation_test.go}.
 *
 * <p>The negative controls: an application that says every exact read succeeded whatever the broker answered is {@code Failed} on the
 * definition's statement and the broker's own evidence; one that never sends the Fetch is {@code Failed} or {@code Invalid} (the window the evidence is read over holds no request); one that reports the identity of the newest incarnation instead of the one it addressed, and one that reports nothing, are
 * {@code Invalid} (admission: the receipt is not an observation of the Fetch it answers).
 */
class TopicIncarnationClientTest {
    private static final Duration BOUND = Duration.ofMinutes(3);
    private static final RunPolicy JUDGED = RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);
    private static final List<ActorBinding.Intervention> POINTERS = List.of(
            new ActorBinding.Intervention("old-pointer", ActorBinding.Mode.EXTERNAL, ConsumerClientBinding.PERSIST_TOPIC_IDENTITY),
            new ActorBinding.Intervention("new-pointer", ActorBinding.Mode.EXTERNAL, ConsumerClientBinding.PERSIST_TOPIC_IDENTITY));

    private static ExecutionTarget target(SidecarProcess sidecar) { return new ExecutionTarget("kfake", Map.of("address", sidecar.address())); }

    private static ExecutionRequest.Hosted<?> request(Kestrel kestrel, SidecarProcess sidecar, OperationBinding binding, boolean chosen) {
        var listed = Catalogue.list().stream().filter(e -> e.id().equals("metadata.topic-incarnation")).reduce((first, second) -> second).orElseThrow();
        var entry = kestrel.catalogue().instantiate(new Catalogue.Reference(listed.id(), listed.revision()), Arguments.of());
        var base = ExecutionRequest.of(entry).on(target(sidecar)).policy(JUDGED);
        return chosen ? base.operations(binding, POINTERS.toArray(new ActorBinding.Intervention[0])) : base.operations(binding);
    }

    private static ScenarioOutcome run(Kestrel kestrel, SidecarProcess sidecar, OperationBinding binding) throws Exception {
        return kestrel.scenarios().run(request(kestrel, sidecar, binding, true), BOUND).scenario().outcome();
    }

    @Test void theApplicationAddressesTheRetiredAndTheCurrentIncarnationByIdentityAndKeepsItsPointersAndTheRecipePasses() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var application = new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE);
            var result = kestrel.scenarios().run(request(kestrel, sidecar, application, true), BOUND);
            assertThat(result.scenario().outcome()).as("%s", result.scenario().outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
            assertThat(result.judgedEvidence()).as("a pass rests on independently witnessed evidence").isPresent();
            // the pointers the application kept at its two checkpoints name two incarnations: the topic it deleted and recreated is not the one it pointed at before
            var pointers = application.persistedPointers();
            assertThat(pointers).hasSize(2);
            assertThat(pointers.get(0)).startsWith("old-pointer=");
            assertThat(pointers.get(1)).startsWith("new-pointer=");
            assertThat(pointers.get(0).substring("old-pointer=".length())).matches("[0-9a-f]{32}").isNotEqualTo(pointers.get(1).substring("new-pointer=".length()));
        }
    }

    @Test void anApplicationThatMisreportsTheExactReadOrTheFetchItNeverSentIsFailedAndOneThatNamesAnotherIdentityIsInvalidNeverAPass() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var accepted = run(kestrel, sidecar, new ConsumerClientBinding(ConsumerClientBinding.Defect.ACCEPTS_EVERY_READ));
            assertThat(accepted).as("a refused Fetch reported as accepted: %s", accepted).isInstanceOf(ScenarioOutcome.Failed.class);
            // a Fetch that was never sent leaves no request in the window the broker's own evidence is read over: the claim cannot be decided, which is never a pass
            var nothing = run(kestrel, sidecar, new ConsumerClientBinding(ConsumerClientBinding.Defect.FETCHES_NOTHING));
            assertThat(nothing).as("a Fetch that was never sent: %s", nothing).isInstanceOfAny(ScenarioOutcome.Failed.class, ScenarioOutcome.Invalid.class);
            // a receipt that names the identity of another incarnation than the one the Metadata it answers reported is not an observation of that Fetch: admission refuses it
            var other = run(kestrel, sidecar, new ConsumerClientBinding(ConsumerClientBinding.Defect.REPORTS_THE_CURRENT_TOPIC_ID));
            assertThat(other).as("%s", other).isInstanceOf(ScenarioOutcome.Invalid.class);
        }
    }

    @Test void anApplicationThatReportsNothingIsInvalidNeverAPass() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var outcome = run(kestrel, sidecar, new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE)));
            assertThat(outcome).as("%s", outcome).isInstanceOf(ScenarioOutcome.Invalid.class);
        }
    }

    @Test void theRecipeIsRefusedBeforeAnythingIsProvisionedUnlessTheCheckpointsAreBoundToTheApplicationsPointer() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var refusal = kestrel.scenarios().preflight(request(kestrel, sidecar, new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE), false)).refusalOutcome();
            assertThat(refusal).as("the plan's checkpoints have no explicit choice").isPresent();
            assertThat(refusal.get()).isNotInstanceOf(ScenarioOutcome.Passed.class);
            var accepted = kestrel.scenarios().preflight(request(kestrel, sidecar, new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE), true));
            assertThat(accepted.canProceed()).as("%s", accepted).isTrue();
            // an intervention the application does not perform is refused by name
            var foreign = ExecutionRequest.of(kestrel.catalogue().instantiate(ConsumerBindingWorkflowTest.TOPIC_INCARNATION, Arguments.of())).on(target(sidecar)).policy(JUDGED)
                    .operations(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE),
                            new ActorBinding.Intervention("old-pointer", ActorBinding.Mode.EXTERNAL, "restart-the-application"), new ActorBinding.Intervention("new-pointer", ActorBinding.Mode.EXTERNAL, "restart-the-application"));
            var unsupported = kestrel.scenarios().preflight(foreign).refusalOutcome();
            assertThat(unsupported).isPresent();
            assertThat(unsupported.get()).isInstanceOf(ScenarioOutcome.Unsupported.class);
            assertThat(((ScenarioOutcome.Unsupported) unsupported.get()).stage()).isEqualTo(UnsupportedStage.PREFLIGHT);
            assertThat(((ScenarioOutcome.Unsupported) unsupported.get()).detail()).contains("restart-the-application");
        }
    }
}
