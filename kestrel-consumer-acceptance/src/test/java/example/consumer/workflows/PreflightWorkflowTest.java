// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package example.consumer.workflows;

import studio.goodlabs.kafka.kestrel.domain.scenario.Arguments;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.kafkaactors.KafkaActorExecutorProvider;
import studio.goodlabs.kafka.kestrel.api.ActorExecutorProvider;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.Preflight;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendProvider;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;

/**
 * Workflow W8, preflight refusal: a request is judged as a whole, without provisioning anything, and each refusal names the part of
 * it that is refused. The backend registered here fails the test if it is ever asked to create a backend, which is the proof that
 * nothing was provisioned.
 */
class PreflightWorkflowTest {
    private static final Catalogue.Reference LOST_RESPONSE = new Catalogue.Reference("produce.before-apply-disconnect-idempotent", "5");
    private static final Catalogue.Reference UNSUPPORTED_PLAN = new Catalogue.Reference("consumer.concurrent-produce-poll", "2");

    /** A backend that exists only to be counted: asking it for a backend is the failure. */
    private static final class UntouchedBackend implements BackendProvider {
        final AtomicInteger asked = new AtomicInteger();
        @Override public String name() { return "untouched"; }
        @Override public ClusterBackend create(Map<String, String> options) {
            asked.incrementAndGet();
            throw new AssertionError("a preflight asked for a backend");
        }
    }

    @Test
    void refusalsAreStructuredAndNothingIsProvisioned() throws Exception {
        var backend = new UntouchedBackend();
        try (var registry = BackendRegistry.of(List.of(backend));
                Kestrel kestrel = Kestrel.builder().sharedRegistry(registry).actorExecutor(new KafkaActorExecutorProvider()).build()) {
            var target = ExecutionTarget.of(backend.name());
            var executor = KafkaActorExecutorProvider.REFERENCE;

            // A request the executor admits is undeterminable at structural depth: the target was not asked.
            var typed = kestrel.catalogue().instantiate(LOST_RESPONSE, Arguments.of("topic", "orders"));
            var structural = kestrel.scenarios().preflight(ExecutionRequest.of(typed).on(target).managed(executor));
            assertThat(structural.status()).isEqualTo(Preflight.Status.UNDETERMINABLE);
            assertThat(structural.target().diagnostics()).extracting(Preflight.Diagnostic::code).containsExactly("target.not-asked");
            assertThat(structural.canProceed()).isTrue();
            assertThat(structural.isRefused()).isFalse();
            assertThat(structural.canProceed()).isTrue();
            assertThat(structural.definitionDigest()).isPresent();

            // A plan the executor cannot honour is Unsupported at PREFLIGHT, in the executor part.
            var unsupported = kestrel.catalogue().instantiate(UNSUPPORTED_PLAN, Arguments.none());
            var capability = kestrel.scenarios().preflight(ExecutionRequest.of(unsupported).on(target).managed(executor));
            assertThat(capability.status()).isEqualTo(Preflight.Status.REFUSED);
            assertThat(capability.definition().status()).isEqualTo(Preflight.Status.ESTABLISHED);
            assertThat(capability.executor().status()).isEqualTo(Preflight.Status.REFUSED);
            assertThat(capability.refusalOutcome().orElseThrow()).isInstanceOfSatisfying(ScenarioOutcome.Unsupported.class,
                    outcome -> assertThat(outcome.stage()).isEqualTo(UnsupportedStage.PREFLIGHT));

            // A combination that cannot be executed is Invalid in the binding part, not an exception: a definition with no typed plan has no managed executor.
            var untyped = studio.goodlabs.kafka.kestrel.api.ScenarioBuilder.named("untyped-lane")
                    .cluster(new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification(1,
                            List.of(new studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec("orders", 1)), studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget.of(3, 7)))
                    .steps(new studio.goodlabs.kafka.kestrel.domain.scenario.Step.StartWorkload(), new studio.goodlabs.kafka.kestrel.domain.scenario.Step.AwaitWorkload())
                    .assertions(new studio.goodlabs.kafka.kestrel.domain.assertion.RequestObservedAssertion(Optional.empty(), 1))
                    .deadline(Duration.ofMinutes(1)).buildExternalPortable();
            var incompatible = kestrel.scenarios().preflight(ExecutionRequest.of(untyped).on(target).managed(executor));
            assertThat(incompatible.binding().status()).isEqualTo(Preflight.Status.REFUSED);
            assertThat(incompatible.refusalOutcome().orElseThrow()).isInstanceOf(ScenarioOutcome.Invalid.class);
            var unbound = kestrel.scenarios().preflight(ExecutionRequest.of(untyped).on(target).unbound());
            assertThat(unbound.binding().status()).isEqualTo(Preflight.Status.REFUSED);
            assertThat(unbound.refusalOutcome().orElseThrow()).isInstanceOf(ScenarioOutcome.Invalid.class);

            // An executor nothing registered is a binding diagnostic; starting it throws before any run exists.
            var missing = ExecutionRequest.of(typed).on(target).managed(new ActorExecutorProvider.Reference("not-installed", "1"));
            var unknown = kestrel.scenarios().preflight(missing);
            assertThat(unknown.status()).isEqualTo(Preflight.Status.REFUSED);
            assertThat(unknown.binding().diagnostics()).extracting(Preflight.Diagnostic::code).containsExactly("executor.unknown");
            assertThat(unknown.isRefused()).isTrue();
            assertThat(unknown.canProceed()).isFalse();
            assertThat(unknown.refusalOutcome()).isEqualTo(Optional.empty());
            assertThatThrownBy(() -> kestrel.scenarios().start(missing)).isInstanceOf(NoSuchElementException.class);

            // A start repeats the check and ends with the very refusal that was reported, still without provisioning.
            try (var run = kestrel.scenarios().start(ExecutionRequest.of(unsupported).on(target).managed(executor))) {
                assertThat(run.await(Duration.ofSeconds(30)).scenario().outcome()).isEqualTo(capability.refusalOutcome().orElseThrow());
            }

            assertThat(backend.asked).as("the backend was never asked to create anything").hasValue(0);
        }
    }
}
