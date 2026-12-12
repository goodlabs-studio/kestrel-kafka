// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.KfakeBackendProvider;
import studio.goodlabs.kafka.kestrel.adapters.kafkaactors.KafkaActorExecutor;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.RunPolicy;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.assertion.Evidence;
import studio.goodlabs.kafka.kestrel.domain.assertion.WireAcksOracle;
import studio.goodlabs.kafka.kestrel.domain.event.EventId;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The acknowledgment oracle's absence-of-response obligation, judged on the evidence an actual run of
 * {@code produce.acknowledgment-modes} revision 2 collected, not on hand-built events. Revision 2 ends each visibility wait as soon as
 * the written value is read instead of after a fixed window, so this shows that the shorter run still records what the oracle needs: the
 * oracle passes on the real evidence (so the check is not vacuous), and a response to the acks=0 request recorded after the later
 * witness, the shape of a delayed illegal answer, makes the same oracle fail.
 */
class AcknowledgmentModesEvidenceTest {
    @Test void aDelayedResponseToTheAcksZeroWriteFailsTheOracleOnTheEvidenceOfARealRevisionTwoRun() throws Exception {
        var definition = Catalogue.instantiate("produce.acknowledgment-modes", "3", Map.of()).definition();
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).actorExecutor(new studio.goodlabs.kafka.kestrel.adapters.kafkaactors.KafkaActorExecutorProvider()).build()) {
            var target = new ExecutionTarget("kfake", Map.of("address", sidecar.address()));
            var execution = ExecutionRequest.of(definition).on(target).policy(RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE)).managed(studio.goodlabs.kafka.kestrel.adapters.kafkaactors.KafkaActorExecutorProvider.REFERENCE);
            var result = kestrel.scenarios().run(execution, Duration.ofMinutes(5));
            assertThat(result.scenario().outcome()).isInstanceOf(ScenarioOutcome.Passed.class);
            Evidence evidence = result.judgedEvidence().orElseThrow();

            var zero = definition.scenario().assertions().stream().filter(WireAcksOracle.class::isInstance).map(WireAcksOracle.class::cast)
                    .filter(o -> o.acks() == 0).toList();
            assertThat(zero).as("the recipe judges exactly one acks=0 write").hasSize(1);
            var oracle = zero.get(0);
            assertThat(oracle.evaluate(evidence).passed()).as("the oracle passes on the real evidence").isTrue();

            var requests = evidence.trace().stream().filter(ScenarioEvent.RequestObserved.class::isInstance).map(ScenarioEvent.RequestObserved.class::cast)
                    .filter(r -> r.api().value() == 0 && r.produceAcks().orElse(Integer.MIN_VALUE) == 0).toList();
            assertThat(requests).as("the acks=0 Produce was observed").hasSize(1);
            var request = requests.get(0);

            long after = evidence.witnesses().get(oracle.after()).frontier().orElseThrow();
            long late = evidence.trace().stream().mapToLong(ScenarioEvent::sequence).max().orElseThrow() + 1;
            assertThat(late).as("the injected answer is recorded after the later witness").isGreaterThan(after);
            var delayed = new ScenarioEvent.ResponseWritten(new EventId("delayed-answer"), late, Instant.EPOCH, request.requestId(),
                    Optional.empty(), Optional.empty(), OptionalInt.empty(), Optional.empty(), Optional.of(request.eventId()));
            var trace = new ArrayList<>(evidence.trace());
            trace.add(delayed);
            var mutated = new Evidence(trace, evidence.witnesses(), evidence.workload());

            var verdict = oracle.evaluate(mutated);
            assertThat(verdict.passed()).as("a delayed answer to an acks=0 write is detected: %s", verdict).isFalse();
        }
    }
}
