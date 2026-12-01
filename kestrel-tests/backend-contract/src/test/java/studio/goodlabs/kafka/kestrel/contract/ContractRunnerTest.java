// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.opentest4j.TestAbortedException;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;

/**
 * The runner of the bites tests keeps three outcomes apart (an assertion is detection, an abort is a skip, anything else is an
 * infrastructure failure that is never detection), runs every method, and holds a flaw to the contract tests that are meant to
 * detect it. Its expectations for these fakes are {@code flaw-expectations/RunnerFakeContract.properties}.
 */
class ContractRunnerTest {

    private static final ClusterSpecification SPEC =
            new ClusterSpecification(1, List.of(new TopicSpec("contract-topic", 1)), KafkaTarget.of(3, 7));

    /** A contract with one method of each kind of ending. */
    interface RunnerFakeContract {
        @org.junit.jupiter.api.Test
        default void passes() {}

        @org.junit.jupiter.api.Test
        default void failsAnAssertion() {
            throw new AssertionError("the contract's own assertion");
        }

        @org.junit.jupiter.api.Test
        default void isNotApplicable() {
            throw new TestAbortedException("not advertised");
        }

        @org.junit.jupiter.api.Test
        default void fails() {
            throw new IllegalArgumentException("a plain exception is no assertion");
        }

        @org.junit.jupiter.api.Test
        default void hitsAWatchdog() {
            throw new ObservationProbe.WatchdogExpired("a real-time watchdog expired");
        }
    }

    /** A contract whose one method waits on the double for an event the double never records. */
    interface WaitsForAnEvent {
        ClusterBackendHolder holder();

        @org.junit.jupiter.api.Test
        default void theRequestIsObserved() {
            try (ClusterSession session = holder().backend().start(SPEC)) {
                ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());
                assertThat(probe.awaitFirst(ScenarioEvent.RequestObserved.class, Duration.ofSeconds(10)))
                        .as("the request the double never records").isPresent();
            }
        }
    }

    /** A contract whose one method waits on a latch that is never counted down, with a real-time timeout. */
    interface WaitsOnALatch {
        @org.junit.jupiter.api.Test
        default void theGateIsReached() throws InterruptedException {
            assertThat(RunWaits.await(new java.util.concurrent.CountDownLatch(1), 30, java.util.concurrent.TimeUnit.MILLISECONDS))
                    .as("the gate was never reached").isTrue();
        }
    }

    interface SwallowsChildWatchdog {
        @Test
        default void anAssertionAfterAChildWatchdogIsNotDetection() throws InterruptedException {
            Thread actor = RunWaits.fork("watchdog-child", () -> {
                try {
                    RunWaits.await(new java.util.concurrent.CountDownLatch(1), 1, java.util.concurrent.TimeUnit.MILLISECONDS);
                } catch (ObservationProbe.WatchdogExpired expected) {
                    // Deliberately swallow it: the harness must still classify the run as infrastructure failure.
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            RunWaits.join(actor, 30_000);
            throw new AssertionError("an unrelated detector assertion");
        }
    }

    @Test
    void aSwallowedChildWatchdogCannotBeReclassifiedAsDetection() {
        ContractRunner.MethodOutcome outcome = ContractRunner.runMethod(SwallowsChildWatchdog.class,
                "anAssertionAfterAChildWatchdogIsNotDetection", time -> new ContractRunner.Target<>(
                        new SwallowsChildWatchdog() {},
                        new ObservingBackend(ObservingBackend.ALL_OBSERVATION, 64, ObservingBackend.Flaw.NONE).withVirtualTime(time)));
        assertThat(outcome.verdict()).isEqualTo(ContractRunner.Verdict.INFRASTRUCTURE_FAILURE);
        assertThat(outcome.cause()).isInstanceOf(ObservationProbe.WatchdogExpired.class);
    }

    record ClusterBackendHolder(ObservingBackend backend) {}

    /**
     * A latch that a contract waits on inside a run has a real-time timeout, which is the harness's bound on the test and says nothing
     * about the backend. Its expiry is an infrastructure failure, and cannot be mistaken for the contract's own assertion catching a flaw
     * (which the assertion that follows the wait would have been, had the wait returned false).
     */
    @Test
    void theExpiryOfALatchTheRunWaitsOnIsAnInfrastructureFailureAndNeverADetection() {
        ContractRunner.Run run = ContractRunner.run("latch", WaitsOnALatch.class, time -> new ContractRunner.Target<>(
                new WaitsOnALatch() {},
                new ObservingBackend(ObservingBackend.ALL_OBSERVATION, 64, ObservingBackend.Flaw.NONE).withVirtualTime(time)));

        assertThat(verdictOf(run, "theGateIsReached")).isEqualTo(ContractRunner.Verdict.INFRASTRUCTURE_FAILURE);
        assertThat(run.detectedBy()).as("a watchdog is never a detection").isEmpty();
        assertThat(run.infrastructureFailures().get(0).cause()).isInstanceOf(ObservationProbe.WatchdogExpired.class);
    }

    private static ContractRunner.Target<RunnerFakeContract> fake(ManualTimeSource time) {
        ObservingBackend backend = new ObservingBackend(ObservingBackend.ALL_OBSERVATION, 64, ObservingBackend.Flaw.NONE)
                .withVirtualTime(time);
        return new ContractRunner.Target<>(new RunnerFakeContract() {}, backend);
    }

    private static ContractRunner.Verdict verdictOf(ContractRunner.Run run, String method) {
        return run.outcomes().stream().filter(o -> o.method().equals(method)).findFirst().orElseThrow().verdict();
    }

    @Test
    void anAssertionIsDetectionAnAbortIsASkipAndAnythingElseIsAnInfrastructureFailure() {
        ContractRunner.Run run = ContractRunner.run("fakes", RunnerFakeContract.class, ContractRunnerTest::fake);

        assertThat(verdictOf(run, "passes")).isEqualTo(ContractRunner.Verdict.PASSED);
        assertThat(verdictOf(run, "failsAnAssertion")).isEqualTo(ContractRunner.Verdict.DETECTED);
        assertThat(verdictOf(run, "isNotApplicable")).isEqualTo(ContractRunner.Verdict.SKIPPED);
        assertThat(verdictOf(run, "fails")).as("a plain exception says nothing about the contract")
                .isEqualTo(ContractRunner.Verdict.INFRASTRUCTURE_FAILURE);
        assertThat(verdictOf(run, "hitsAWatchdog")).as("a real-time watchdog is never detection")
                .isEqualTo(ContractRunner.Verdict.INFRASTRUCTURE_FAILURE);
        assertThat(run.detectedBy()).containsExactly("failsAnAssertion");
        assertThat(run.skipped()).containsExactly("isNotApplicable");
        assertThat(run.infrastructureFailures()).extracting(ContractRunner.MethodOutcome::method)
                .containsExactlyInAnyOrder("fails", "hitsAWatchdog");
    }

    @Test
    void everyTestMethodOfTheContractIsRun() {
        ContractRunner.Run run = ContractRunner.run("fakes", RunnerFakeContract.class, ContractRunnerTest::fake);

        assertThat(run.outcomes()).hasSize(ContractRunner.testMethods(RunnerFakeContract.class).size()).hasSize(5);
        assertThat(run.outcomes()).extracting(ContractRunner.MethodOutcome::method)
                .containsExactlyInAnyOrder("passes", "failsAnAssertion", "isNotApplicable", "fails", "hitsAWatchdog");
    }

    @Test
    void aFailureOfAnInfrastructureKindFailsTheCheckInsteadOfCountingAsDetection() {
        ContractRunner.Run run = ContractRunner.run("fakes", RunnerFakeContract.class, ContractRunnerTest::fake);

        assertThatThrownBy(run::requireNoInfrastructureFailure).isInstanceOf(AssertionError.class)
                .hasMessageContaining("never taken for detection").hasMessageContaining("hitsAWatchdog");
        // the watchdog is not a collateral error that an expectation could pin, whatever the file says
        assertThatThrownBy(run::requireDetectedAsExpected).isInstanceOf(AssertionError.class)
                .hasMessageContaining("never taken for detection");
    }

    @Test
    void aFlawIsHeldToTheContractTestsThatAreMeantToDetectIt() {
        ContractRunner.Run intended = new ContractRunner.Run("RunnerFakeContract", "intended",
                List.of(outcome("failsAnAssertion", ContractRunner.Verdict.DETECTED), outcome("passes", ContractRunner.Verdict.PASSED)));
        assertThat(intended.requireDetectedAsExpected().detectedBy()).containsExactly("failsAnAssertion");

        ContractRunner.Run unrelated = new ContractRunner.Run("RunnerFakeContract", "intended",
                List.of(outcome("failsAnAssertion", ContractRunner.Verdict.DETECTED), outcome("passes", ContractRunner.Verdict.DETECTED)));
        assertThatThrownBy(unrelated::requireDetectedAsExpected).isInstanceOf(AssertionError.class)
                .hasMessageContaining("not by the intended contract tests").hasMessageContaining("unrelated failures [passes]");

        ContractRunner.Run missing = new ContractRunner.Run("RunnerFakeContract", "intended",
                List.of(outcome("failsAnAssertion", ContractRunner.Verdict.PASSED), outcome("passes", ContractRunner.Verdict.PASSED)));
        assertThatThrownBy(missing::requireDetectedAsExpected).isInstanceOf(AssertionError.class)
                .hasMessageContaining("intended but passing [failsAnAssertion]");

        ContractRunner.Run unknownFlaw = new ContractRunner.Run("RunnerFakeContract", "a flaw nobody stated the detector of",
                List.of(outcome("failsAnAssertion", ContractRunner.Verdict.DETECTED)));
        assertThatThrownBy(unknownFlaw::requireDetectedAsExpected).isInstanceOf(AssertionError.class)
                .hasMessageContaining("no expectation for");
    }

    /**
     * A skip is not a failure, so a contract method that is applicable and starts to skip (a capability assumption that no longer holds)
     * would look like a method that detected nothing. What is skipped is part of the outcome the matrix states: a method that skips
     * without being expected to, or one expected to skip that runs, is reported, and a flaw whose skips nobody stated is refused.
     */
    @Test
    void aMethodThatStartsToSkipAndOneThatStopsAreReportedAndTheSkipsMustBeStated() {
        ContractRunner.Run startsToSkip = new ContractRunner.Run("RunnerFakeContract", "intended",
                List.of(outcome("failsAnAssertion", ContractRunner.Verdict.DETECTED), outcome("passes", ContractRunner.Verdict.SKIPPED)));
        assertThatThrownBy(startsToSkip::requireDetectedAsExpected).isInstanceOf(AssertionError.class)
                .hasMessageContaining("the methods that are skipped are not the expected ones")
                .hasMessageContaining("Now skipped and not expected to be: [passes]");

        ContractRunner.Run stopsSkipping = new ContractRunner.Run("RunnerFakeContract", "skipping",
                List.of(outcome("failsAnAssertion", ContractRunner.Verdict.DETECTED), outcome("passes", ContractRunner.Verdict.PASSED)));
        assertThatThrownBy(stopsSkipping::requireDetectedAsExpected).isInstanceOf(AssertionError.class)
                .hasMessageContaining("expected to be skipped and not: [passes]");

        ContractRunner.Run asStated = new ContractRunner.Run("RunnerFakeContract", "skipping",
                List.of(outcome("failsAnAssertion", ContractRunner.Verdict.DETECTED), outcome("passes", ContractRunner.Verdict.SKIPPED)));
        assertThat(asStated.requireDetectedAsExpected().skipped()).containsExactly("passes");

        ContractRunner.Run unstated = new ContractRunner.Run("RunnerFakeContract", "no-skip-statement",
                List.of(outcome("failsAnAssertion", ContractRunner.Verdict.DETECTED), outcome("passes", ContractRunner.Verdict.PASSED)));
        assertThatThrownBy(unstated::requireDetectedAsExpected).isInstanceOf(AssertionError.class)
                .hasMessageContaining("no skip expectation for 'no-skip-statement'");
    }

    @Test
    void aMatrixThatLostAMethodIsReported() {
        ContractRunner.Run fewer = new ContractRunner.Run("RunnerFakeContract", "intended",
                List.of(outcome("failsAnAssertion", ContractRunner.Verdict.DETECTED)));

        assertThatThrownBy(fewer::requireDetectedAsExpected).isInstanceOf(AssertionError.class)
                .hasMessageContaining("declares 1 @Test methods and the matrix expects 2");
    }

    /**
     * A flaw that records nothing is detected by the contract's own assertion, after the logical deadline of the wait for it: the
     * clock was moved to that deadline once, by the driver, and the verdict is detection, not an infrastructure failure.
     */
    @Test
    void aWaitForAnEventTheDoubleNeverRecordsIsDetectedByTheAssertionAtItsLogicalDeadline() {
        ContractRunner.MethodOutcome outcome = ContractRunner.runMethod(WaitsForAnEvent.class, "theRequestIsObserved", time -> {
            ObservingBackend backend = new ObservingBackend(ObservingBackend.ALL_OBSERVATION, 64, ObservingBackend.Flaw.NONE)
                    .withVirtualTime(time)
                    .withLogicalObservationDeadlines();
            return new ContractRunner.Target<>((WaitsForAnEvent) () -> new ClusterBackendHolder(backend), backend);
        });

        assertThat(outcome.verdict()).as("%s", outcome.cause()).isEqualTo(ContractRunner.Verdict.DETECTED);
        assertThat(outcome.cause()).isInstanceOf(AssertionError.class).hasMessageContaining("the request the double never records");
        assertThat(outcome.clockAdvances()).as("the clock moved once, to the deadline of the wait").isEqualTo(1);
    }

    /** Which exceptions an expectation may pin as a flaw's collateral error, and which never. */
    @Test
    void onlyAPlainExceptionOfTheContractsOwnFlowCanBePinnedAsACollateralError() {
        ContractRunner.Run pinned = new ContractRunner.Run("RunnerFakeContract", "collateral",
                List.of(outcome("failsAnAssertion", ContractRunner.Verdict.DETECTED),
                        new ContractRunner.MethodOutcome("fails", ContractRunner.Verdict.INFRASTRUCTURE_FAILURE,
                                new IllegalArgumentException("x"), Duration.ZERO, 0)));
        assertThat(pinned.requireDetectedAsExpected().detectedBy()).containsExactly("failsAnAssertion");

        ContractRunner.Run notPinnable = new ContractRunner.Run("RunnerFakeContract", "collateral",
                List.of(outcome("failsAnAssertion", ContractRunner.Verdict.DETECTED),
                        new ContractRunner.MethodOutcome("fails", ContractRunner.Verdict.INFRASTRUCTURE_FAILURE,
                                new ObservationProbe.WatchdogExpired("x"), Duration.ZERO, 0)));
        assertThatThrownBy(notPinnable::requireDetectedAsExpected).isInstanceOf(AssertionError.class)
                .hasMessageContaining("never taken for detection");
    }

    private static ContractRunner.MethodOutcome outcome(String method, ContractRunner.Verdict verdict) {
        return new ContractRunner.MethodOutcome(method, verdict,
                verdict == ContractRunner.Verdict.DETECTED ? new AssertionError("x") : null, Duration.ZERO, 0);
    }
}
