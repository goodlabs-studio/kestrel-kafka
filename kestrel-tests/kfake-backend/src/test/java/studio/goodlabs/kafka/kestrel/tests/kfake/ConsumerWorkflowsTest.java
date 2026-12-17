// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import studio.goodlabs.kafka.kestrel.domain.scenario.Arguments;
import studio.goodlabs.kafka.kestrel.domain.identity.CheckpointRef;
import studio.goodlabs.kafka.kestrel.domain.identity.WitnessRef;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.KfakeBackendProvider;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.ExternalRun;
import studio.goodlabs.kafka.kestrel.api.ExternalWorkloadBinding;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.Preflight;
import studio.goodlabs.kafka.kestrel.api.RunHandle;
import studio.goodlabs.kafka.kestrel.api.RunPolicy;
import studio.goodlabs.kafka.kestrel.api.ScenarioBuilder;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.assertion.Comparison;
import studio.goodlabs.kafka.kestrel.domain.assertion.ExactLogOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariant;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariantOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorBinding;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorReportContract;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.domain.scenario.Fragment;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Derivation;
import studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioExtension;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * The consumer workflows through public APIs only, against the real kfake sidecar, with the consumer's own Kafka client as the
 * system under test: test an implementation (#345), compose with consumer-specific obligations (#346) and author a new
 * experiment (#347). The harness drives the declared workload and says what its own code did; KESTREL judges from witnesses it
 * took itself, so a defective client cannot be made to pass by what the harness claims.
 */
class ConsumerWorkflowsTest {
    private static final Duration BOUND = Duration.ofMinutes(3);
    private static final String TOPIC = "orders";
    private static final String CLIENT = "order-publisher/1";
    private static final Catalogue.Reference LOST_RESPONSE = new Catalogue.Reference("produce.before-apply-disconnect-idempotent", "5");

    private static ExecutionTarget target(SidecarProcess sidecar) {
        return new ExecutionTarget("kfake", Map.of("address", sidecar.address()));
    }

    private static final RunPolicy JUDGED = RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);

    private static final ActorBinding.Intervention FLUSH = new ActorBinding.Intervention("baseline", ActorBinding.Mode.EXTERNAL, OrderPublisherBinding.FLUSH_CACHE);

    /**
     * Runs a definition through the team's own publisher. The binding is told what to do, one operation at a time, in the order the
     * definition declares; this helper holds no checkpoint, no record and no readback position.
     */
    private static RunHandle.Result<WorkloadObservations> run(Kestrel kestrel, SidecarProcess sidecar, PortableScenario definition, boolean resilient,
            boolean intervene) throws Exception {
        var binding = new OrderPublisherBinding(resilient);
        var request = ExecutionRequest.of(definition).on(target(sidecar)).policy(JUDGED);
        return kestrel.scenarios().run(intervene ? request.operations(binding, FLUSH) : request.operations(binding), BOUND);
    }

    @Test void testAnImplementation() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            // --8<-- [start:test-an-implementation]
            var entry = kestrel.catalogue().instantiate(LOST_RESPONSE, Arguments.of("topic", TOPIC));
            var request = ExecutionRequest.of(entry).on(target(sidecar)).policy(JUDGED).operations(new OrderPublisherBinding(true));
            var result = kestrel.scenarios().run(request, BOUND);
            Kestrel.assertPassed(result.scenario());
            // --8<-- [end:test-an-implementation]
            assertThat(result.judgedEvidence()).as("a pass rests on independently witnessed evidence").isPresent();

            // A defective implementation is detected by what KESTREL itself observed, not by what the binding reports.
            var defective = run(kestrel, sidecar, entry.definition(), false, false);
            assertThat(defective.scenario().outcome()).isInstanceOf(ScenarioOutcome.Failed.class);
            var failed = ((ScenarioOutcome.Failed) defective.scenario().outcome()).assertions();
            assertThat(failed).filteredOn(a -> !a.passed()).as("the retry-identity oracle did not accept the missing retry").isNotEmpty();
        }
    }

    // --8<-- [start:consumer-extension]
    /**
     * The consumer's obligation about evidence the experiment already collects: it adds no step and no action, so it changes nothing
     * the experiment does and needs no slot. The base's own witness "before" is taken at the pause named "baseline".
     */
    private static ScenarioExtension consumerObligation(long expectedEndOffset) {
        var partition = new studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition(TOPIC, 0);
        var obligation = new StateInvariantOracle("the application has sent exactly the record before the pause", List.of(
                new StateInvariant.EndOffset("before", partition, Comparison.EXACTLY, expectedEndOffset)));
        return new ScenarioExtension("order-publisher-recovery", List.of(), List.of(), List.of(obligation));
    }

    /**
     * A change to what the experiment does: the consumer's own witness at the pause and its own intervention there. Neither is something
     * KESTREL can show leaves the experiment unchanged, so it is a derived definition: renamed, it states which base assertions it
     * keeps, and its lineage names the entry it came from.
     */
    private static Derivation consumerDerivation(Catalogue.Entry entry, long expectedEndOffset) {
        var partition = new studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition(TOPIC, 0);
        var witness = new Step.Witness("application-check", new StateRequest(
                new StateQuery.PartitionOffsets(Set.of(partition)), ConsistencyGuarantee.AT_LEAST_FRONTIER), Step.WitnessTiming.WHEN_REACHED);
        var obligation = new StateInvariantOracle("the application has flushed before the pause", List.of(
                new StateInvariant.EndOffset("application-check", partition, Comparison.EXACTLY, expectedEndOffset)));
        return Derivation.from(entry).renamed("order-publisher-flush-recovery").restateAll()
                .atCheckpoint("baseline", true, witness).assertThat(obligation).build();
    }
    // --8<-- [end:consumer-extension]

    @Test void composeAGenericExperimentWithConsumerSpecificObligations() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var entry = kestrel.catalogue().instantiate(LOST_RESPONSE, Arguments.of("topic", TOPIC));
            // --8<-- [start:compose]
            var composed = kestrel.scenarios().compose(entry, consumerObligation(1));
            var requirements = kestrel.scenarios().inspect(composed);
            var request = ExecutionRequest.of(composed).on(target(sidecar)).policy(JUDGED).operations(new OrderPublisherBinding(true));
            assertThat(kestrel.scenarios().preflight(request).canProceed()).isTrue();
            var result = kestrel.scenarios().run(request, BOUND);
            Kestrel.assertPassed(result.scenario());
            // --8<-- [end:compose]
            assertThat(requirements.union()).isNotEmpty();
            assertThat(composed.lineage().orElseThrow().baseDigest()).as("the lineage names the entry it extends")
                    .isEqualTo(studio.goodlabs.kafka.kestrel.definition.DefinitionDigest.of(entry).orElseThrow());
            assertThat(((ScenarioOutcome.Passed) result.scenario().outcome()).assertions()).extracting(AssertionResult::assertion)
                    .as("the generic and the consumer obligations are both judged")
                    .contains("the application has sent exactly the record before the pause")
                    .hasSizeGreaterThan(1);

            // The consumer's own obligation can fail on its own: the base still passes, and the composition does not.
            var wrongExpectation = kestrel.scenarios().compose(entry, consumerObligation(5));
            var outcome = run(kestrel, sidecar, wrongExpectation, true, false).scenario().outcome();
            assertThat(outcome).isInstanceOf(ScenarioOutcome.Failed.class);
            var judged = ((ScenarioOutcome.Failed) outcome).assertions();
            assertThat(judged).filteredOn(a -> !a.passed()).extracting(AssertionResult::assertion)
                    .containsExactly("the application has sent exactly the record before the pause");

            // A defective application still fails the base obligations inside the composition.
            var defective = run(kestrel, sidecar, composed, false, false).scenario().outcome();
            assertThat(defective).isInstanceOf(ScenarioOutcome.Failed.class);
            assertThat(((ScenarioOutcome.Failed) defective).assertions()).filteredOn(a -> !a.passed()).extracting(AssertionResult::assertion)
                    .as("the preserved base obligation is what failed").anyMatch(name -> name.contains("retry"));

            // A product intervention and an extra witness change what the experiment does: a derived definition, never the original.
            // --8<-- [start:derive]
            var derived = kestrel.scenarios().derive(consumerDerivation(entry, 1));
            var flushed = run(kestrel, sidecar, derived, true, true);
            Kestrel.assertPassed(flushed.scenario());
            // --8<-- [end:derive]
            assertThat(derived.lineage().orElseThrow().kind()).isEqualTo(studio.goodlabs.kafka.kestrel.domain.scenario.Lineage.Kind.DERIVATION);
            assertThat(derived.actorPlan().orElseThrow().interventionCheckpoints()).containsExactly("baseline");
            assertThat(((ScenarioOutcome.Passed) flushed.scenario().outcome()).assertions()).extracting(AssertionResult::assertion)
                    .contains("the application has flushed before the pause");
        }
    }

    // --8<-- [start:author-experiment]
    private static Fragment endOffsetProbe() {
        var topic = Fragment.Parameter.string("topic", "[a-z]+", Optional.empty());
        var witness = new Step.Witness("end-${topic}", new StateRequest(
                new StateQuery.PartitionOffsets(Set.of(new studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition("${topic}", 0))),
                ConsistencyGuarantee.AT_LEAST_FRONTIER), Step.WitnessTiming.AFTER_WORKLOAD);
        return new Fragment("end-offset-probe", List.of(topic), List.of(witness));
    }

    private static ScenarioBuilder ledgerExperiment(int expectedRecords) {
        var partition = new studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition("ledger", 0);
        var records = new ArrayList<StateValue.LogRecord>();
        for (int i = 0; i < expectedRecords; i++)
            records.add(new StateValue.LogRecord(i, null, ("entry-" + i).getBytes(StandardCharsets.UTF_8)));
        return ScenarioBuilder.named("ledger-appends-are-durable")
                .cluster(new ClusterSpecification(1, List.of(new TopicSpec("ledger", 1)), KafkaTarget.of(3, 7)))
                .steps(new Step.StartWorkload(), new Step.AwaitWorkload())
                .include(endOffsetProbe(), Map.of("topic", "ledger"))
                .steps(new Step.Witness("records", new StateRequest(new StateQuery.LogRead(partition, 32, ReadIsolation.READ_UNCOMMITTED),
                        ConsistencyGuarantee.UNORDERED), Step.WitnessTiming.AFTER_WORKLOAD))
                .assertions(new StateInvariantOracle("every acknowledged append is durable", List.of(
                        new StateInvariant.EndOffset("end-ledger", partition, Comparison.EXACTLY, expectedRecords))),
                        new ExactLogOracle(WitnessRef.log("records"), partition, 0, expectedRecords, records))
                .deadline(BOUND);
    }
    // --8<-- [end:author-experiment]

    @Test void authorAndExecuteANewExperiment() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            // --8<-- [start:author-and-run]
            var experiment = ledgerExperiment(3).buildExternalPortable();
            var binding = ExternalWorkloadBinding.untyped(ClientProfile.declared(CLIENT, Set.of()));
            var request = ExecutionRequest.of(experiment).on(target(sidecar)).policy(JUDGED).external(binding);
            var preflight = kestrel.scenarios().preflight(request);
            assertThat(preflight.definition().status()).isEqualTo(Preflight.Status.ESTABLISHED);
            assertThat(preflight.canProceed()).isTrue();
            assertThat(kestrel.scenarios().inspect(experiment).union()).isNotEmpty();
            var outcomes = new ArrayList<ScenarioOutcome>();
            for (int appended : new int[] {3, 2}) {
                try (var run = kestrel.scenarios().startExternal(request)) {
                    var bootstrap = run.awaitEndpoints(BOUND).get(0);
                    try (var app = new OrderPublisher(bootstrap, true)) {
                        for (int i = 0; i < appended; i++) app.publish("ledger", 0, null, "entry-" + i);
                    }
                    run.complete(new ExternalRun.Bare());
                    outcomes.add(run.await(BOUND).scenario().outcome());
                }
            }
            assertThat(outcomes.get(0)).isInstanceOf(ScenarioOutcome.Passed.class);
            // The application that stops short of the expectation is judged by the independent witness, not its own claim.
            assertThat(outcomes.get(1)).isInstanceOf(ScenarioOutcome.Failed.class);
            // --8<-- [end:author-and-run]
        }
    }

    @Test void anInvalidOrUnsupportedAuthoredExperimentIsRefusedBeforeAnythingIsProvisioned() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            // Invalid: a workload that is awaited but never started cannot be causally sound.
            var invalid = ScenarioBuilder.named("awaits-nothing")
                    .cluster(new ClusterSpecification(1, List.of(new TopicSpec("ledger", 1)), KafkaTarget.of(3, 7)))
                    .steps(new Step.AwaitWorkload()).assertions(new studio.goodlabs.kafka.kestrel.domain.assertion.RequestObservedAssertion(Optional.empty(), 1))
                    .deadline(BOUND).buildExternalPortable();
            assertThat(kestrel.scenarios().preflight(ExecutionRequest.of(invalid).on(target(sidecar))
                    .external(ExternalWorkloadBinding.untyped(ClientProfile.declared(CLIENT, Set.of())))).refusalOutcome()).containsInstanceOf(ScenarioOutcome.Invalid.class);
            assertThat(org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class, () -> kestrel.scenarios().inspect(invalid))).isNotNull();

            // Unsupported: a capability the backend does not advertise is named, and refused before any cluster exists.
            var missing = new CapabilityId("cluster.mutation.expand-partitions");
            var demanding = ledgerExperiment(1).requiring(Set.of(new CapabilityRequirement(missing))).buildExternalPortable();
            // The sidecar answers the static capability question; no cluster is ever started for the refused experiment.
            try (var run = kestrel.scenarios().startExternal(ExecutionRequest.of(demanding).on(target(sidecar)).policy(JUDGED)
                    .external(ExternalWorkloadBinding.untyped(ClientProfile.declared(CLIENT, Set.of()))))) {
                var outcome = run.await(Duration.ofSeconds(60)).scenario().outcome();
                assertThat(outcome).isInstanceOf(ScenarioOutcome.Unsupported.class);
                assertThat(((ScenarioOutcome.Unsupported) outcome).missing()).contains(missing);
                assertThat(((ScenarioOutcome.Unsupported) outcome).stage()).isEqualTo(UnsupportedStage.PREFLIGHT);
            }
        }
    }
}
