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
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.KfakeBackendProvider;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.PhaseExecutor;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.assertion.ReadbackReport;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.scenario.Arguments;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;

/**
 * The Java-only {@link PhaseExecutor} bridge (#525 S7, design 8.4), against the real kfake sidecar. KESTREL walks the phases of a retained legacy
 * recipe; the executor performs an operation and reads back, holds no checkpoint, value or position, and is judged like any binding.
 */
class PhaseExecutorWorkflowTest {
    private static final Duration BOUND = Duration.ofMinutes(3);
    private static final Catalogue.Reference LEGACY = new Catalogue.Reference("produce.after-apply-response-loss-retry", "8");

    private static ExecutionTarget target(SidecarProcess sidecar) { return new ExecutionTarget("kfake", Map.of("address", sidecar.address())); }

    /** Wraps the order publisher's executor and changes one thing about it. */
    private static PhaseExecutor altered(PhaseExecutor real, java.util.function.UnaryOperator<List<ReadbackReport.ObservedRecord>> readback, boolean noReadback,
            Set<Catalogue.Operation> operations) {
        return new PhaseExecutor() {
            @Override public ClientProfile clientProfile() { return real.clientProfile(); }
            @Override public Set<Catalogue.Operation> operations() { return operations; }
            @Override public Session open(BootstrapEndpoints endpoints) throws Exception {
                var session = real.open(endpoints);
                return new Session() {
                    @Override public void perform(PhaseInputs inputs) throws Exception { session.perform(inputs); }
                    @Override public List<ReadbackReport.ObservedRecord> readback(ReadRequest request) throws Exception {
                        return noReadback ? null : readback.apply(session.readback(request));
                    }
                    @Override public void close() { session.close(); }
                };
            }
        };
    }

    @Test void theEngineWalksThePhasesAndJudgesWhatTheExecutorActuallyReadBack() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var entry = kestrel.catalogue().instantiate(LEGACY, Arguments.of("topic", "orders", "prefix", "example-"));
            var real = new OrderPublisherPhases();
            var passed = kestrel.scenarios().run(ExecutionRequest.of(entry).on(target(sidecar)).phases(real), BOUND);
            assertThat(passed.scenario().outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
            assertThat(passed.report()).isPresent();

            // An executor that reports a record it never read is Failed on the engine's judgment of the declared readback.
            var tampered = altered(real, read -> read.stream().map(r -> new ReadbackReport.ObservedRecord(r.partition(), r.offset(), r.key(), "tampered")).toList(),
                    false, real.operations());
            assertThat(kestrel.scenarios().run(ExecutionRequest.of(entry).on(target(sidecar)).phases(tampered), BOUND).scenario().outcome())
                    .isInstanceOf(ScenarioOutcome.Failed.class);

            // An executor that returns no readback at all has supplied no observation: Invalid, never a pass.
            var silent = altered(real, read -> read, true, real.operations());
            assertThat(kestrel.scenarios().run(ExecutionRequest.of(entry).on(target(sidecar)).phases(silent), BOUND).scenario().outcome())
                    .isInstanceOf(ScenarioOutcome.Invalid.class);
        }
    }

    @Test void anOperationTheExecutorDoesNotDeclareIsUnsupportedAtPreflightAndNothingIsProvisioned() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var entry = kestrel.catalogue().instantiate(LEGACY, Arguments.of("topic", "orders", "prefix", "example-"));
            var none = altered(new OrderPublisherPhases(), read -> read, false, Set.of());
            var request = ExecutionRequest.of(entry).on(target(sidecar)).phases(none);
            var preflight = kestrel.scenarios().preflight(request);
            assertThat(preflight.executor().diagnostics().get(0).code()).isEqualTo("executor.phase-operation-unsupported");
            var outcome = kestrel.scenarios().run(request, BOUND).scenario().outcome();
            assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Unsupported.class, unsupported -> assertThat(unsupported.stage()).isEqualTo(UnsupportedStage.PREFLIGHT));

            // A recipe with an operation the bridge cannot hand over as inputs only (a transaction) is refused whatever the executor declares.
            var transaction = Catalogue.list().stream().filter(e -> e.phases().stream().anyMatch(p -> p.operation() == Catalogue.Operation.COMMIT_TRANSACTION)).findFirst();
            if (transaction.isPresent()) {
                var every = altered(new OrderPublisherPhases(), read -> read, false, Set.of(Catalogue.Operation.values()));
                var refused = kestrel.scenarios().preflight(ExecutionRequest.of(transaction.get()).on(target(sidecar)).phases(every));
                assertThat(refused.executor().diagnostics().get(0).code()).isEqualTo("executor.phase-operation-unsupported");
            }
        }
    }

    @Test void aPhaseExecutorIsForALegacyPhaseRecipeAndNotForATypedPlan() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var typed = kestrel.catalogue().instantiate(new Catalogue.Reference("produce.before-apply-disconnect-idempotent", "2"), Arguments.of());
            var preflight = kestrel.scenarios().preflight(ExecutionRequest.of(typed).on(target(sidecar)).phases(new OrderPublisherPhases()));
            assertThat(preflight.binding().diagnostics().get(0).code()).isEqualTo("binding.phases-for-typed-plan");
            assertThat(preflight.refusal()).containsInstanceOf(ScenarioOutcome.Invalid.class);
        }
    }
}
