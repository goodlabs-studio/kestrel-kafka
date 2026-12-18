// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import studio.goodlabs.kafka.kestrel.domain.scenario.OperationRequest;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.BiFunction;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
import studio.goodlabs.kafka.kestrel.adapters.grpc.KfakeBackendProvider;
import studio.goodlabs.kafka.kestrel.adapters.kafkaactors.KafkaActorExecutor;
import studio.goodlabs.kafka.kestrel.adapters.kafkaactors.KafkaActorExecutorProvider;
import studio.goodlabs.kafka.kestrel.api.OperationBinding;
import studio.goodlabs.kafka.kestrel.api.ActorExecutorProvider;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.RunPolicy;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import org.junit.jupiter.api.Tag;

/**
 * Source-verified qualification of the distributed managed provider (#344): every registered catalogue revision the actual
 * {@link KafkaActorExecutorProvider} admits is run on kfake through the public managed lane and must Pass; every one it refuses must be
 * refused at PREFLIGHT with the blocker named. The inventory is generated from the catalogue, so a new revision is judged without editing
 * this class, and the tests below prove the inventory itself fails when a revision is neither run-and-Passed nor refused with a blocker.
 * The same inventory is run again from the pinned consumer against the staged artifacts (kestrel-consumer-acceptance).
 */
@Tag("slice:S15")
class ManagedQualificationTest {
    private static SidecarProcess sidecar;
    private static final Duration RUN = Duration.ofMinutes(5);
    private static final Catalogue.Reference ONE = new Catalogue.Reference("produce.held-head-pipeline", "7");

    @BeforeAll static void startSidecar() { sidecar = new SidecarProcess(0); }
    @AfterAll static void stopSidecar() { if (sidecar != null) sidecar.close(); }

    private static ExecutionTarget target() {
        return new ExecutionTarget("kfake", Map.of("address", sidecar.address()));
    }

    private static RunPolicy policy() {
        return RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);
    }

    private static Kestrel kestrel(BackendRegistry registry, ActorExecutorProvider provider) {
        return Kestrel.builder().sharedRegistry(registry).actorExecutor(provider).build();
    }

    /** One Kestrel and the real provider for the whole inventory; each run opens its own session on the shared sidecar. */
    @TestFactory Stream<DynamicTest> everyRegisteredRevisionIsPassedOrRefusedAtPreflightWithItsBlocker() {
        var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
        // The real executor, its final reports replayed through the incremental admission before the engine reads them: every recipe it runs also proves that the receipts
        // an honest executor gives are admitted one action at a time, which is what a consumer's own binding is held to (#525, S21).
        var real = new KafkaActorExecutorProvider();
        var kestrel = kestrel(registry, new ActorExecutorProvider() {
            @Override public Descriptor descriptor() { return real.descriptor(); }
            @Override public OperationBinding create() { return ReceiptReplay.replaying(real.create()); }
        });
        var seen = new ConcurrentLinkedQueue<ManagedQualification.Established>();
        var tests = ManagedQualification.inventory(kestrel, target(), policy(), KafkaActorExecutorProvider.REFERENCE, RUN, seen::add);
        // The last generated test accounts for the inventory and tears the shared instance down.
        var accounting = DynamicTest.dynamicTest("the inventory accounts for every candidate", () -> {
            try {
                var candidates = ManagedQualification.candidates(kestrel);
                assertThat(seen).extracting(ManagedQualification.Established::reference).containsExactlyInAnyOrderElementsOf(candidates);
                assertThat(seen.stream().filter(ManagedQualification.Established::qualified)).as("at least one admitted revision was run").isNotEmpty();
                ManagedQualification.writeReport(kestrel, List.copyOf(seen), KafkaActorExecutorProvider.REFERENCE, "kfake", "source", SourceVerificationEvidence.fromBuild());
            } finally {
                kestrel.close();
                registry.close();
            }
        });
        return Stream.concat(tests, Stream.of(accounting));
    }

    private static ActorExecutorProvider providerOf(Supplier<OperationBinding> make) {
        var real = new KafkaActorExecutorProvider().descriptor();
        return new ActorExecutorProvider() {
            @Override public Descriptor descriptor() { return new Descriptor(new Reference("inventory-test-provider", "1"), "test provider", real.clientProfile()); }
            @Override public OperationBinding create() { return make.get(); }
        };
    }

    /** The real executor with its reports changed and its admission replaced: how a provider can admit a plan and then not deliver. */
    private static OperationBinding wrapping(UnaryOperator<List<WorkloadObservations>> reports, BiFunction<OperationBinding, OperationRequest, Optional<String>> admission) {
        var real = new KafkaActorExecutor();
        return new OperationBinding() {
            @Override public ClientProfile clientProfile() { return real.clientProfile(); }
            @Override public Capabilities capabilities() { return real.capabilities(); }
            @Override public Optional<String> unsupported(OperationRequest d, ExecutionTarget t) { return admission.apply(real, d); }
            @Override public Session open(ActorWorkload plan, BootstrapEndpoints endpoints, BindingContext context) throws Exception {
                var session = real.open(plan, endpoints, context);
                return new Session() {
                    @Override public void execute(studio.goodlabs.kafka.kestrel.domain.identity.ActionId ordinal, ActorWorkload.Action action) throws Exception { session.execute(ordinal, action); }
                    @Override public List<WorkloadObservations> reports() { return reports.apply(session.reports()); }
                    @Override public void close() { session.close(); }
                };
            }
        };
    }

    @Test void aRevisionThatIsAdmittedButReturnsABadOutcomeFailsTheInventory() throws Exception {
        // Admits what the real executor admits, then reports no read at all: the engine judges Invalid, which is not a pass.
        var provider = providerOf(() -> wrapping(r -> r.stream().filter(x -> !(x instanceof ActorReadReport)).toList(),
                (real, d) -> real.unsupported(d, ExecutionTarget.of("kfake"))));
        try (var registry = BackendRegistry.of(List.of(new KfakeBackendProvider())); var kestrel = kestrel(registry, provider)) {
            assertThatThrownBy(() -> ManagedQualification.establish(kestrel, ONE, target(), policy(), provider.descriptor().reference(), RUN))
                    .isInstanceOf(AssertionError.class).hasMessageContaining("admitted by the provider but did not pass");
        }
    }

    @Test void aRevisionRefusedWithoutANamedBlockerFailsTheInventory() throws Exception {
        var provider = providerOf(() -> wrapping(r -> r, (real, d) -> Optional.of(" ")));
        try (var registry = BackendRegistry.of(List.of(new KfakeBackendProvider())); var kestrel = kestrel(registry, provider)) {
            assertThatThrownBy(() -> ManagedQualification.establish(kestrel, ONE, target(), policy(), provider.descriptor().reference(), RUN))
                    .isInstanceOf(AssertionError.class);
        }
    }

    @Test void aRevisionRefusedAtPreflightWithItsBlockerIsNotQualifiedAndNeverAPass() throws Exception {
        var provider = providerOf(() -> wrapping(r -> r, (real, d) -> Optional.of("this test provider cannot execute the plan")));
        try (var registry = BackendRegistry.of(List.of(new KfakeBackendProvider())); var kestrel = kestrel(registry, provider)) {
            var established = ManagedQualification.establish(kestrel, ONE, target(), policy(), provider.descriptor().reference(), RUN);
            assertThat(established.qualified()).isFalse();
            assertThat(established.blocker()).hasValueSatisfying(b -> assertThat(b).contains("cannot execute the plan"));
        }
    }
}
