// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package example.consumer.workflows;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.opentest4j.TestAbortedException;
import studio.goodlabs.kafka.kestrel.adapters.junit5.KestrelTest;
import studio.goodlabs.kafka.kestrel.adapters.junit5.ScenarioFailedError;
import studio.goodlabs.kafka.kestrel.adapters.junit5.ScenarioNotVerifiedError;
import studio.goodlabs.kafka.kestrel.adapters.junit5.Scenarios;
import studio.goodlabs.kafka.kestrel.adapters.kafkaactors.KafkaActorExecutorProvider;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.SuitePolicy;
import studio.goodlabs.kafka.kestrel.domain.scenario.Arguments;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;

/**
 * Workflow W12, JUnit, from the published artifacts only: a test receives the one {@code Kestrel} facade and the outcome policy over it,
 * builds the same request a Java or a remote consumer would, and only a run that {@code Passed} passes the test. Each other outcome is
 * mapped by the table of ADR-0008 and never rewritten, and skipping is an explicit policy, never the default.
 */
@Timeout(600)
@KestrelTest(backend = "kfake", executors = KafkaActorExecutorProvider.class)
class JUnitWorkflowTest {
    private static final Catalogue.Reference LOST_RESPONSE = new Catalogue.Reference("produce.before-apply-disconnect-idempotent", "3");
    private static final Catalogue.Reference UNSUPPORTED_PLAN = new Catalogue.Reference("consumer.concurrent-produce-poll", "2");
    private static final Duration BOUND = Duration.ofMinutes(5);

    // --8<-- [start:junit-facade]
    @Test
    void aCatalogueExperimentRunsThroughTheFacadeAndOnlyPassedPassesTheTest(Kestrel kestrel, Scenarios scenarios) {
        var entry = kestrel.catalogue().instantiate(LOST_RESPONSE, Arguments.of("topic", "orders"));
        var request = ExecutionRequest.of(entry).on(scenarios.target()).managed(KafkaActorExecutorProvider.REFERENCE);

        var result = scenarios.run(request);                      // start + await + require: returns only if the run Passed

        assertThat(result.scenario().outcome()).isInstanceOfSatisfying(ScenarioOutcome.Passed.class, passed ->
                assertThat(passed.assertions()).allMatch(AssertionResult::passed));
    }
    // --8<-- [end:junit-facade]

    @Test
    void aBindingThatIsJudgedDefectiveFailsTheTestWithTheAssertionsThatDidNotHold(Kestrel kestrel, Scenarios scenarios) {
        var entry = kestrel.catalogue().instantiate(LOST_RESPONSE, Arguments.of("topic", "orders"));
        var request = ExecutionRequest.of(entry).on(scenarios.target()).operations(new OrderPublisherBinding(false));

        ScenarioFailedError failure = assertThrows(ScenarioFailedError.class, () -> scenarios.run(request));

        assertThat(failure.result().outcome()).isInstanceOfSatisfying(ScenarioOutcome.Failed.class, failed ->
                assertThat(failed.assertions()).anyMatch(assertion -> !assertion.passed()));
    }

    @Test
    void aRunTheTestAwaitsItselfIsMappedByTheSameTable(Kestrel kestrel, Scenarios scenarios) throws Exception {
        var entry = kestrel.catalogue().instantiate(LOST_RESPONSE, Arguments.of("topic", "orders"));
        var request = ExecutionRequest.of(entry).on(scenarios.target()).operations(new OrderPublisherBinding(true));

        try (var run = kestrel.scenarios().start(request)) {
            var result = scenarios.require(run.await(BOUND));
            assertThat(result.report()).as("the reads the binding reported are judged, not trusted").isPresent();
        }
    }

    @Test
    void aPlanTheExecutorCannotHonourFailsTheTestByDefaultAndNamesWhatIsMissing(Kestrel kestrel, Scenarios scenarios) {
        var entry = kestrel.catalogue().instantiate(UNSUPPORTED_PLAN, Arguments.none());
        var request = ExecutionRequest.of(entry).on(scenarios.target()).managed(KafkaActorExecutorProvider.REFERENCE);

        ScenarioNotVerifiedError failure = assertThrows(ScenarioNotVerifiedError.class, () -> scenarios.run(request));

        assertThat(failure.result().outcome()).isInstanceOf(ScenarioOutcome.Unsupported.class);
        assertThat(failure).hasMessageContaining("unsupported at PREFLIGHT");
    }

    @Test
    @KestrelTest(backend = "kfake", executors = KafkaActorExecutorProvider.class, unsupported = SuitePolicy.UNSUPPORTED_IS_SKIP)
    void skippingIsAnExplicitPolicyAndTheTestIsAbortedNeverPassed(Kestrel kestrel, Scenarios scenarios) {
        var entry = kestrel.catalogue().instantiate(UNSUPPORTED_PLAN, Arguments.none());
        var request = ExecutionRequest.of(entry).on(scenarios.target()).managed(KafkaActorExecutorProvider.REFERENCE);

        TestAbortedException aborted = assertThrows(TestAbortedException.class, () -> scenarios.run(request));

        assertThat(aborted).hasMessageContaining("aborted, not passed");
    }
}
