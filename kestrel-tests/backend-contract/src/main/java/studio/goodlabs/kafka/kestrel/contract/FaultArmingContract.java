// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.in.FaultHandle;
import studio.goodlabs.kafka.kestrel.application.port.in.FaultLifecycle;
import studio.goodlabs.kafka.kestrel.application.port.in.FaultWait;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.application.service.SessionFaultLifecycle;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;

/**
 * Required of a backend that advertises {@link CoreCapabilities#FAULT_ARMING}. It is skipped
 * only when the capability is not advertised; once advertised it always runs.
 *
 * <p>Contract tests that need Kafka traffic (occurrence counting, per-request event order)
 * are added with the first backend that processes requests.
 */
public interface FaultArmingContract extends ObservationFixture {

    @Test
    default void armAcknowledgesTheRuleItInstalled() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(CoreCapabilities.FAULT_ARMING));

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ArmedRule armed = session.faults().arm(ContractSamples.faultRule("rule-1"));

            assertThat(armed.id()).isEqualTo(ContractSamples.faultRule("rule-1").id());
        }
    }

    @Test
    default void armedRuleCanBeDisarmed() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(CoreCapabilities.FAULT_ARMING));

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ArmedRule armed = session.faults().arm(ContractSamples.faultRule("rule-1"));

            assertThatCode(() -> session.faults().disarm(armed.id())).doesNotThrowAnyException();
        }
    }

    // --- typed refusals (#160): a backend says why it refused, and never as a transport failure ---

    @Test
    default void armingARuleThatIsAlreadyArmedIsAlreadyExistsAndChangesNothing() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(CoreCapabilities.FAULT_ARMING));

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ArmedRule armed = session.faults().arm(ContractSamples.faultRule("rule-1"));

            assertThatThrownBy(() -> session.faults().arm(ContractSamples.faultRule("rule-1")))
                    .as("a duplicate rule id is already-exists, never a transport failure or an invalid argument")
                    .isInstanceOf(BackendError.AlreadyExists.class);

            assertThatCode(() -> session.faults().disarm(armed.id()))
                    .as("the first rule is still armed, so it can be disarmed once")
                    .doesNotThrowAnyException();
        }
    }

    @Test
    default void disarmingARuleThatIsNotArmedIsNotFound() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(CoreCapabilities.FAULT_ARMING));

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            assertThatThrownBy(() -> session.faults().disarm(ContractSamples.faultRule("never-armed").id()))
                    .as("an unknown rule id is not-found, never a silent success")
                    .isInstanceOf(BackendError.NotFound.class);

            ArmedRule armed = session.faults().arm(ContractSamples.faultRule("rule-1"));
            session.faults().disarm(armed.id());
            assertThatThrownBy(() -> session.faults().disarm(armed.id()))
                    .as("a rule that was already disarmed is not armed")
                    .isInstanceOf(BackendError.NotFound.class);
        }
    }

    @Test
    default void theReplayCursorIsPresentExactlyWhenTheSessionSupportsObservation() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(CoreCapabilities.FAULT_ARMING));

        ClusterBackend backend = createBackend();
        try (ClusterSession session = backend.start(sampleSpec())) {
            // What the session negotiated, not what the backend advertises in general.
            boolean observation = session.runtimeCapabilities().supports(CoreCapabilities.OBSERVATION);
            ArmedRule armed = session.faults().arm(ContractSamples.faultRule("rule-1"));

            assertThat(armed.replayCursor().isPresent())
                    .as("arm acknowledges always, and returns a cursor if and only if the session supports observation")
                    .isEqualTo(observation);
        }
    }

    // --- the lifecycle (#68): these need traffic, so they apply to a backend whose test class supplies it ---

    private void assumeLifecycleCanBeShown() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(CoreCapabilities.FAULT_ARMING));
        Assumptions.assumeTrue(createBackend().capabilities().supports(CoreCapabilities.OBSERVATION));
        Assumptions.assumeTrue(observationTraffic().isPresent(), "the test class supplies no traffic");
        Assumptions.assumeTrue(
                createBackend().capabilities().supports(studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities.RULE_MATCHED),
                "the backend does not record RuleMatched, so a handle cannot count or wait");
    }

    @Test
    default void aDisarmedRuleIsNoLongerMatchedByTrafficThatWouldHaveMatchedIt() {
        assumeLifecycleCanBeShown();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ArmedRule armed = session.faults().arm(observationFaultRule("lifecycle-gone"));
            session.faults().disarm(armed.id());
            ObservationProbe probe =
                    ObservationProbe.subscribe(session, ReplayPosition.from(armed.replayCursor().getAsLong()));

            ObservationTraffic traffic = observationTraffic().get();
            traffic.sendMatchingRequest(session, observationFaultRule("lifecycle-gone"));
            List<ScenarioEvent> seen = catchUp(probe, traffic.lastRecordedSequence(session));

            assertThat(seen).as("the request was observed").anyMatch(e -> e instanceof ScenarioEvent.RequestObserved);
            assertThat(seen)
                    .as("and the disarmed rule did not match it, so it left nothing armed")
                    .noneMatch(e -> e instanceof ScenarioEvent.RuleMatched m && m.ruleId().equals(armed.id()));
        }
    }

    @Test
    default void aHandleWaitSucceedsWhenTheRuleMatchedBeforeTheWaitWasCalled() {
        assumeLifecycleCanBeShown();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            FaultLifecycle lifecycle = new SessionFaultLifecycle(session);
            FaultHandle handle = lifecycle.arm(observationFaultRule("lifecycle-fired"));
            ObservationTraffic traffic = observationTraffic().get();
            traffic.sendMatchingRequest(session, observationFaultRule("lifecycle-fired"));
            // The request is finished and recorded before the wait is called.
            long boundary = traffic.lastRecordedSequence(session);
            assertThat(boundary).isGreaterThan(handle.replayCursor().getAsLong());

            FaultWait wait = handle.waitMatched(observationTimeout());

            assertThat(wait).isInstanceOf(FaultWait.Fired.class);
            assertThat(handle.hits()).isEqualTo(1);
            assertThat(lifecycle.disarmAll().clean()).isTrue();
        }
    }

    @Test
    default void aHandleWaitForAFaultThatDoesNotFireTimesOutWithATypedResult() {
        assumeLifecycleCanBeShown();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            FaultLifecycle lifecycle = new SessionFaultLifecycle(session);
            FaultHandle handle = lifecycle.arm(observationFaultRule("lifecycle-idle"));

            FaultWait wait = handle.waitMatched(Duration.ofMillis(300));

            assertThat(wait).isInstanceOfSatisfying(FaultWait.TimedOut.class, t -> assertThat(t.hits()).isZero());
            lifecycle.disarmAll();
        }
    }

    @Test
    default void disarmAllLeavesNothingArmedThroughTheLifecycleSoTheNextScenarioSeesNoLeftoverRule() {
        assumeLifecycleCanBeShown();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            FaultLifecycle lifecycle = new SessionFaultLifecycle(session);
            FaultHandle first = lifecycle.arm(observationFaultRule("lifecycle-a"));
            lifecycle.arm(observationFaultRule("lifecycle-b"));

            FaultLifecycle.DisarmReport reset = lifecycle.disarmAll();

            assertThat(reset.clean()).isTrue();
            assertThat(lifecycle.armed()).isEmpty();
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.from(first.replayCursor().getAsLong()));
            ObservationTraffic traffic = observationTraffic().get();
            traffic.sendMatchingRequest(session, observationFaultRule("lifecycle-a"));
            List<ScenarioEvent> seen = catchUp(probe, traffic.lastRecordedSequence(session));
            assertThat(seen).noneMatch(e -> e instanceof ScenarioEvent.RuleMatched);
        }
    }

    @Test
    default void armingAndDisarmingRepeatedlyKeepsTheBackendUsable() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(CoreCapabilities.FAULT_ARMING));

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            for (int i = 0; i < 200; i++) {
                ArmedRule armed = session.faults().arm(ContractSamples.faultRule("churn-" + i));
                session.faults().disarm(armed.id());
            }
            // The same id can be armed again once it was disarmed.
            ArmedRule again = session.faults().arm(ContractSamples.faultRule("churn-0"));
            assertThat(again.id().value()).isEqualTo("churn-0");
        }
    }
}
