// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.in.ClusterOpening;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityRegistry;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterRequest;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.SuitePolicy;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;

/**
 * Given a backend that refuses with a typed kind, when a scenario or an opening ends on it, then the
 * outcome is an infrastructure error that names the kind: never Invalid (a backend cannot always tell
 * that the scenario is wrong), never Unsupported, never a pass, and the kinds stay distinct (ADR-0004).
 */
class TypedBackendErrorOutcomesTest {

    private static final List<BackendError> TYPED = List.of(
            new BackendError.NotFound("no rule 'r'"),
            new BackendError.AlreadyExists("rule 'r' is already armed"),
            new BackendError.InvalidArgument("a broker id must fit an int32"),
            new BackendError.ResourceExhausted("too many sessions"),
            new BackendError.Unresolved(
                    "executing mutation create-topic", BackendError.Unresolved.Cause.TIMEOUT, "no answer", null),
            new BackendError.Unrecognised(99, "a kind from a newer backend"));

    private static Scenario scenario() {
        return new Scenario(
                "typed",
                new ClusterSpecification(1, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 7)),
                Set.of(),
                List.of(),
                List.of(),
                Duration.ofSeconds(30));
    }

    @Test
    void anAdmittedRunThatEndsOnATypedKindIsAnInfrastructureErrorNamingTheKind() {
        for (BackendError failure : TYPED) {
            RecordingBackend backend = new RecordingBackend();
            ScenarioExecutionService service = new ScenarioExecutionService(backend, (s, session) -> {
                throw failure;
            });

            ScenarioOutcome outcome = service.execute(scenario());

            assertThat(outcome).as(failure.kind()).isInstanceOfSatisfying(ScenarioOutcome.InfrastructureError.class, e ->
                    assertThat(e.detail()).contains(failure.getClass().getSimpleName(), failure.getMessage()));
            assertThat(backend.sessionsClosed).as(failure.kind() + " still releases the session").hasValue(1);
        }
    }

    @Test
    void anInvalidArgumentIsNeverInvalidAndNeverSkippable() {
        ScenarioOutcome outcome = ClusterGate.failed(new BackendError.InvalidArgument("bad"), ClusterGate.Stage.RUN);

        assertThat(outcome)
                .isNotInstanceOf(ScenarioOutcome.Invalid.class)
                .isNotInstanceOf(ScenarioOutcome.Unsupported.class);
        assertThat(SuitePolicy.UNSUPPORTED_IS_SKIP.failsBuild(outcome)).isTrue();
    }

    @Test
    void theKindsAreNotCollapsedIntoOneAnother() {
        List<String> details = TYPED.stream()
                .map(e -> ((ScenarioOutcome.InfrastructureError) ClusterGate.failed(e, ClusterGate.Stage.RUN)).detail())
                .toList();

        assertThat(details).doesNotHaveDuplicates();
        assertThat(details.get(0)).startsWith("NotFound");
        assertThat(details.get(1)).startsWith("AlreadyExists");
        assertThat(details.get(2)).startsWith("InvalidArgument");
        assertThat(details.get(3)).startsWith("ResourceExhausted");
        assertThat(details.get(4)).startsWith("Unresolved");
        assertThat(details.get(5)).startsWith("Unrecognised");
    }

    @Test
    void aTypedKindBeforeTheRunIsStillAnInfrastructureErrorNotUnsupported() {
        for (ClusterGate.Stage stage : List.of(ClusterGate.Stage.PREFLIGHT, ClusterGate.Stage.START)) {
            for (BackendError failure : TYPED) {
                assertThat(ClusterGate.failed(failure, stage)).as(stage + " " + failure.kind())
                        .isInstanceOf(ScenarioOutcome.InfrastructureError.class);
            }
        }
    }

    @Test
    void openingAClusterThatFailsOnATypedKindKeepsTheKind() {
        RecordingBackend backend = new RecordingBackend();
        backend.startFailure = new BackendError.ResourceExhausted("no more sessions");

        ClusterOpening opening = new ClusterOpeningService(backend, CompatibilityRegistry.knowingNothing())
                .open(ClusterRequest.of(new ClusterSpecification(1, List.of(), KafkaTarget.of(3, 7))));

        assertThat(opening).isInstanceOfSatisfying(ClusterOpening.InfrastructureError.class, e ->
                assertThat(e.detail()).contains("ResourceExhausted", "no more sessions"));
    }
}
