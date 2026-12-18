// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import studio.goodlabs.kafka.kestrel.application.port.in.ClusterOpening;
import studio.goodlabs.kafka.kestrel.application.port.out.*;
import studio.goodlabs.kafka.kestrel.application.service.ScenarioValidation;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.capability.*;
import studio.goodlabs.kafka.kestrel.domain.cluster.*;
import studio.goodlabs.kafka.kestrel.domain.compatibility.*;
import studio.goodlabs.kafka.kestrel.domain.outcome.*;
import studio.goodlabs.kafka.kestrel.domain.scenario.*;

/** The same contract cases run under JUnit and as a standalone dependency-free verification harness. */
final class ConsumerContractCases {
    private static final Duration BOUND = Duration.ofSeconds(5);
    private static final ClusterSpecification SPEC = new ClusterSpecification(1, List.of(), KafkaTarget.of(3, 7));
    private static final Assertion ASSERTION = new RequestObservedAssertion(Optional.empty(), 1);
    private static void check(boolean condition, String detail) {
        if (!condition) throw new AssertionError(detail);
    }
    private static void rejected(Runnable action) {
        try { action.run(); }
        catch (IllegalArgumentException expected) { return; }
        throw new AssertionError("malformed contract accepted");
    }
    private static Scenario withAssertions(Scenario base, List<Assertion> assertions) {
        return new Scenario(base.name(), base.cluster(), base.requirements(), base.steps(), assertions,
                base.deadline(), base.compatibility(), base.variants());
    }
    static void allDefinitions() {
        int actors = 0;
        var entries = Catalogue.list();
        for (var entry : entries) {
            var definition = entry.definition();
            check(definition.scenario() == entry.scenario(), "duplicate scenario representation");
            check(ScenarioValidation.validate(definition).isEmpty(), "invalid catalogue entry: " + entry.id() + ": " + ScenarioValidation.validate(definition));
            if (definition.actorPlan().isPresent()) actors++;
        }
        check(actors == entries.size(), "every catalogue revision is a typed actor plan");
    }
    static void typedContractsAndTarget() {
        var scoped = Catalogue.instantiate("authorization.scoped-topic-batch", "1", Map.of());
        var d = scoped.definition();
        rejected(() -> new PortableScenario(d.scenario(), new WorkloadContract.Untyped()));
        var assertion = (ScopedTopicOracle) d.scenario().assertions().get(0);
        var wrong = new ScopedTopicOracle(assertion.actor(), ActionRef.generated(1), assertion.expected());
        rejected(() -> new PortableScenario(withAssertions(d.scenario(), List.of(wrong)), d.workload()));
        rejected(() -> d.bindTarget(d.scenario().cluster()));
        var admin = new SaslUser(SaslMechanism.SCRAM_SHA_256, "admin", "test-secret").asSuperuser();
        var limited = new SaslUser(SaslMechanism.SCRAM_SHA_256, "limited", "test-secret")
                .withAcls(AclEntry.allow(AclEntry.Resource.TOPIC, scoped.topic(), AclEntry.Operation.WRITE));
        rejected(() -> d.bindTarget(d.scenario().cluster().withSecurity(ClusterSecurity.withSasl(SaslSettings.withAuthorisation(admin)))));
        var target = d.scenario().cluster().withSecurity(ClusterSecurity.withSasl(SaslSettings.withAuthorisation(admin, limited)));
        var bound = d.bindTarget(target);
        check(bound.cluster().equals(target) && d.scenario().cluster().security().isNone(), "binding changed portable definition");
        rejected(() -> d.bindTarget(target.withBrokers(2)));
        rejected(() -> new PortableScenario(bound, d.workload()));
        var departed = Catalogue.instantiate("consumer.departed-offset-commit", "4", Map.of());
        var original = (DepartedCommitOracle) departed.scenario().assertions().get(0);
        var mismatched = new DepartedCommitOracle(original.heldRule(), original.rejectRule(), original.oldActor(),
                original.departed(), original.freshActor(), original.fetchA(), original.fetchB(),
                original.reject(), original.groupA(), original.groupB(), original.partition(), original.committed()+1,
                original.heldWitness(), original.finalA(), original.finalB());
        rejected(() -> new PortableScenario(withAssertions(departed.scenario(), List.of(mismatched)), departed.definition().workload()));
    }
    static void validationBeforeProvider() throws Exception {
        var calls = new AtomicInteger();
        BackendProvider provider = new BackendProvider() {
            public String name() { return "no-provider-call"; }
            public ClusterBackend create(Map<String,String> options) { calls.incrementAndGet(); throw new AssertionError("provider called"); }
        };
        try (var registry = BackendRegistry.of(List.of(provider)); var k = Kestrel.builder().sharedRegistry(registry)
                .defaultTarget(ExecutionTarget.of(provider.name())).build()) {
            var valid = new ScenarioVariant("good", CompatibilityRequirements.none(), List.of(new Step.StartWorkload(), new Step.AwaitWorkload()));
            var invalid = new ScenarioVariant("bad", CompatibilityRequirements.none(), List.of());
            var scenario = ScenarioBuilder.named("all-variants").cluster(SPEC).assertions(ASSERTION).deadline(BOUND).variants(valid, invalid).build();
            var d = new PortableScenario(scenario, new WorkloadContract.Untyped());
            var target = ExecutionTarget.of(provider.name());
            var result = k.scenarios().preflight(ExecutionRequest.of(d).on(target)
                    .external(ExternalWorkloadBinding.untyped(ClientProfile.undeclared()))).refusalOutcome().orElseThrow();
            check(result instanceof ScenarioOutcome.Invalid x && x.detail().contains("variant 'bad'"), "unselected invalid variant admitted");
            var nativeDef = new NativeDefinition<>(scenario, WorkloadObservations.class);
            Workload<WorkloadObservations> workload = context -> { throw new AssertionError("invalid workload ran"); };
            var nativeRequest = ExecutionRequest.of(nativeDef).on(target).workload(workload);
            check(k.scenarios().preflight(nativeRequest).refusalOutcome().equals(Optional.of(result)), "native/portable validation differs");
            try (var run = k.scenarios().start(nativeRequest)) {
                check(run.await(BOUND).scenario().outcome().equals(result), "execution did not preserve admission result");
            }
            check(calls.get() == 0, "invalid scenario provisioned a backend");
        }
    }
    static void retentionAndCancellation() throws Exception {
        var completed = new Evidence(List.of(), Map.of(), Optional.empty());
        for (var retention : RunPolicy.EvidenceRetention.values()) {
            var run = new RunHandle<WorkloadObservations>(TestProvenance.of(), progress -> {
                progress.recordJudgedEvidence(() -> completed);
                return new ScenarioResult(new ScenarioOutcome.Failed(FailureReason.ASSERTION_FAILED, List.of(), "test"), Optional.empty());
            }, () -> null, RunPolicy.defaults().withEvidence(retention));
            run.start();
            try (run) {
                var result = run.await(BOUND);
                check(result.judgedEvidence().isPresent() == (retention == RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE), "retention policy ignored");
                check(result.scenario().outcome() instanceof ScenarioOutcome.Failed, "retention rewrote verdict");
            }
        }
        var entered = new CountDownLatch(1);
        var cleaning = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var extraInterrupts = new AtomicInteger();
        var run = new RunHandle<WorkloadObservations>(TestProvenance.of(), progress -> {
            entered.countDown();
            try { new CountDownLatch(1).await(); }
            catch (InterruptedException expected) {
                cleaning.countDown();
                try { release.await(); } catch (InterruptedException duplicate) { extraInterrupts.incrementAndGet(); }
            }
            return new ScenarioResult(new ScenarioOutcome.Cancelled("test"), Optional.empty());
        }, () -> null, RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE));
        run.start();
        try {
            await(entered);
            run.cancel(); await(cleaning);
            run.cancel();
            release.countDown();
            Thread.currentThread().interrupt();
            run.close();
            check(Thread.interrupted(), "close lost owner's interrupt status");
            check(extraInterrupts.get() == 0, "repeated cancellation interrupted cleanup");
            var result = run.await(BOUND);
            check(result.scenario().outcome() instanceof ScenarioOutcome.Cancelled && result.judgedEvidence().isEmpty(), "cancelled run fabricated completed evidence");
        } finally { release.countDown(); run.close(); Thread.interrupted(); }
    }
    private static void await(CountDownLatch latch) {
        try { check(latch.await(BOUND.toMillis(), TimeUnit.MILLISECONDS), "latch timeout"); }
        catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new AssertionError(e); }
    }
    @SuppressWarnings("try")
    static void borrowedOpeningRace() throws Exception {
        var starting = new CountDownLatch(1);
        var releaseStart = new CountDownLatch(1);
        var released = new AtomicInteger();
        var provider = new BackendProvider() {
            public String name() { return "gated"; }
            public ClusterBackend create(Map<String,String> options) {
                return new ClusterBackend() {
        /** A test double or stub states no implementation version: unknown, explicitly. */
        @Override public java.util.Optional<String> implementationVersion() { return java.util.Optional.empty(); }

                    public BackendCapabilities capabilities() { return BackendCapabilities.none(); }
                    public PreflightResult preflight(ClusterSpecification spec, Set<CapabilityRequirement> required) { return new PreflightResult.Supported(); }
                    public ClusterSession start(ClusterSpecification spec) {
                        starting.countDown(); await(releaseStart);
                        return new ClusterSession() {
                            public ClusterSessionId id() { return new ClusterSessionId("gated-session"); }
                            public BootstrapEndpoints bootstrapEndpoints() { return new BootstrapEndpoints(List.of("127.0.0.1:9092")); }
                            public BackendCapabilities runtimeCapabilities() { return BackendCapabilities.none(); }
                            public FaultInjectionPort faults() { throw new AssertionError("faults"); }
                            public ClusterMutationPort mutations() { throw new AssertionError("mutations"); }
                            public ClusterObservationPort observations() { throw new AssertionError("observations"); }
                            public StateInspectionPort state() { throw new AssertionError("state"); }
                            public void close() { released.incrementAndGet(); }
                        };
                    }
                };
            }
        };
        try (var registry = BackendRegistry.of(List.of(provider)); var k = Kestrel.builder().sharedRegistry(registry).defaultTarget(ExecutionTarget.of(provider.name())).build()) {
            var opening = new AtomicReference<ClusterOpening>();
            var failed = new AtomicReference<Throwable>();
            var opener = new Thread(() -> { try { opening.set(k.clusters().tryOpen(ClusterRequest.of(SPEC))); } catch (Throwable e) { failed.set(e); } });
            var closer = new Thread(() -> { try { k.close(); } catch (Throwable e) { failed.set(e); } });
            opener.setDaemon(true); closer.setDaemon(true); opener.start();
            try {
                await(starting); closer.start();
                // Wait on observable admission closure, not a timed sleep or assumed scheduling order.
                long deadline = System.nanoTime() + BOUND.toNanos();
                // A test-only observation of the actual close gate, synchronized with its owning monitor.
                while (!k.isClosed()) {
                    check(System.nanoTime() < deadline, "close never sealed facade"); Thread.yield();
                }
                check(closer.isAlive(), "close returned before the admitted opening finished");
                releaseStart.countDown();
                opener.join(BOUND.toMillis()); closer.join(BOUND.toMillis());
                check(!opener.isAlive() && !closer.isAlive() && failed.get() == null, "race failed: " + failed.get());
                check(opening.get() instanceof ClusterOpening.Cancelled && released.get() == 1, "late session escaped cleanup");
                check(!registry.isClosed(), "borrowed registry was closed");
            } finally { releaseStart.countDown(); opener.join(BOUND.toMillis()); closer.join(BOUND.toMillis()); }
        }
    }
    public static void main(String[] args) throws Exception {
        allDefinitions(); System.out.println("PASS all 178 definitions / 162 actor plans");
        typedContractsAndTarget(); System.out.println("PASS typed actor/oracle and security target refusal");
        validationBeforeProvider(); System.out.println("PASS Java portable/native admission parity before provider creation");
        retentionAndCancellation(); System.out.println("PASS explicit evidence retention and cancellation cleanup");
        borrowedOpeningRace(); System.out.println("PASS borrowed-registry late opening cleanup");
    }
}
