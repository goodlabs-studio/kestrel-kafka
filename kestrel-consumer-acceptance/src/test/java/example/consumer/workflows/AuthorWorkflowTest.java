// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package example.consumer.workflows;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.ExternalRun;
import studio.goodlabs.kafka.kestrel.api.ExternalWorkloadBinding;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.Preflight;
import studio.goodlabs.kafka.kestrel.api.RunPolicy;
import studio.goodlabs.kafka.kestrel.api.ScenarioBuilder;
import studio.goodlabs.kafka.kestrel.domain.assertion.Comparison;
import studio.goodlabs.kafka.kestrel.domain.assertion.ExactLogOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.RequestObservedAssertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariant;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariantOracle;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.identity.WitnessRef;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.scenario.Fragment;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * Workflow W3, author a new experiment, from the published artifacts only: a builder-authored definition with a reusable fragment is
 * inspected, preflighted and run against the packaged sidecar, a stopped-short implementation is judged {@code Failed} on the witness
 * KESTREL took itself, and an invalid or unsupported definition is refused before anything is provisioned.
 */
@Timeout(600)
class AuthorWorkflowTest {
    private static final Duration BOUND = Duration.ofMinutes(3);
    private static final String CLIENT = "order-publisher/1";
    private static final RunPolicy JUDGED = RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);

    private static ExecutionTarget target(Path cache) { return new ExecutionTarget("kfake", Map.of("cache-dir", cache.toString())); }

    /** A reusable, parameterised fragment: the end offset of the named topic, witnessed once the workload is done. */
    private static Fragment endOffsetProbe() {
        var topic = Fragment.Parameter.string("topic", "[a-z]+", Optional.empty());
        var witness = new Step.Witness("end-${topic}", new StateRequest(
                new StateQuery.PartitionOffsets(Set.of(new TopicPartition("${topic}", 0))),
                ConsistencyGuarantee.AT_LEAST_FRONTIER), Step.WitnessTiming.AFTER_WORKLOAD);
        return new Fragment("end-offset-probe", List.of(topic), List.of(witness));
    }

    private static ScenarioBuilder ledgerExperiment(int expectedRecords) {
        var partition = new TopicPartition("ledger", 0);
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

    @Test
    void aNewExperimentIsAuthoredValidatedAndRun(@TempDir Path cache) throws Exception {
        try (var kestrel = Kestrel.builder().defaultTarget(target(cache)).build()) {
            var experiment = ledgerExperiment(3).buildExternalPortable();
            var binding = ExternalWorkloadBinding.untyped(ClientProfile.declared(CLIENT, Set.of()));
            var request = ExecutionRequest.of(experiment).on(target(cache)).policy(JUDGED).external(binding);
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
                    var result = run.await(BOUND);
                    assertThat(result.provenance()).isEqualTo(run.provenance());
                    assertThat(result.provenance().definitionName()).isEqualTo("ledger-appends-are-durable");
                    outcomes.add(result.scenario().outcome());
                }
            }
            assertThat(outcomes.get(0)).isInstanceOf(ScenarioOutcome.Passed.class);
            // The application that stops short of the expectation is judged by the independent witness, not by its own claim.
            assertThat(outcomes.get(1)).isInstanceOf(ScenarioOutcome.Failed.class);
        }
    }

    @Test
    void anInvalidOrUnsupportedAuthoredExperimentIsRefusedBeforeAnythingIsProvisioned(@TempDir Path cache) throws Exception {
        try (var kestrel = Kestrel.builder().defaultTarget(target(cache)).build()) {
            // Invalid: a workload that is awaited but never started cannot be causally sound.
            var invalid = ScenarioBuilder.named("awaits-nothing")
                    .cluster(new ClusterSpecification(1, List.of(new TopicSpec("ledger", 1)), KafkaTarget.of(3, 7)))
                    .steps(new Step.AwaitWorkload()).assertions(new RequestObservedAssertion(Optional.empty(), 1))
                    .deadline(BOUND).buildExternalPortable();
            assertThat(kestrel.scenarios().preflight(ExecutionRequest.of(invalid).on(target(cache))
                    .external(ExternalWorkloadBinding.untyped(ClientProfile.declared(CLIENT, Set.of())))).refusalOutcome()).containsInstanceOf(ScenarioOutcome.Invalid.class);
            assertThatThrownBy(() -> kestrel.scenarios().inspect(invalid)).isInstanceOf(IllegalArgumentException.class);

            // Unsupported: a capability the backend does not advertise is named, and refused before any cluster exists.
            var missing = new CapabilityId("cluster.mutation.expand-partitions");
            var demanding = ledgerExperiment(1).requiring(Set.of(new CapabilityRequirement(missing))).buildExternalPortable();
            try (var run = kestrel.scenarios().startExternal(ExecutionRequest.of(demanding).on(target(cache)).policy(JUDGED)
                    .external(ExternalWorkloadBinding.untyped(ClientProfile.declared(CLIENT, Set.of()))))) {
                var outcome = run.await(Duration.ofSeconds(60)).scenario().outcome();
                assertThat(outcome).isInstanceOf(ScenarioOutcome.Unsupported.class);
                assertThat(((ScenarioOutcome.Unsupported) outcome).missing()).contains(missing);
                assertThat(((ScenarioOutcome.Unsupported) outcome).stage()).isEqualTo(UnsupportedStage.PREFLIGHT);
            }
        }
    }
}
