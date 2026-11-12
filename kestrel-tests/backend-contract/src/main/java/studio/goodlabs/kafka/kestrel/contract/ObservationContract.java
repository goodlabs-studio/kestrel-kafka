package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Required of a backend that advertises {@link CoreCapabilities#OBSERVATION} (ADR-0006): a
 * recorder with a gap-free sequence that starts at 1, strict replay, an atomic live position, and
 * a loss that fails only the affected subscription and is never concealed. Skipped only when the
 * capability is not advertised.
 *
 * <p>These tests drive the recorder by arming rules, which records {@code RuleArmed} and needs no
 * Kafka client. What arises from requests is proven by the per-event contracts.
 */
public interface ObservationContract extends ObservationFixture {

    @Test
    default void armReturnsTheCursorOfExactlyItsRuleArmedEvent() {
        assumeAdvertised(CoreCapabilities.OBSERVATION);
        requireArming();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ArmedRule armed = session.faults().arm(ContractSamples.faultRule("rule-1"));

            assertThat(armed.replayCursor())
                    .as("observation is negotiated, so arm must return the RuleArmed sequence")
                    .isPresent();
            ObservationProbe probe =
                    ObservationProbe.subscribe(session, ReplayPosition.from(armed.replayCursor().getAsLong()));
            assertThat(probe.awaitEvents(1, observationTimeout())).isTrue();
            ScenarioEvent first = probe.events().get(0);
            assertThat(first).isInstanceOf(ScenarioEvent.RuleArmed.class);
            assertThat(first.sequence()).isEqualTo(armed.replayCursor().getAsLong());
            assertThat(((ScenarioEvent.RuleArmed) first).ruleId()).isEqualTo(armed.id());
        }
    }

    @Test
    default void aLateSubscriberReplaysWhatWasRecordedBeforeItSubscribed() {
        assumeAdvertised(CoreCapabilities.OBSERVATION);
        requireArming();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            session.faults().arm(ContractSamples.faultRule("first"));
            session.faults().arm(ContractSamples.faultRule("second"));

            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.startOfSession());

            assertThat(probe.awaitEvents(2, observationTimeout())).isTrue();
            assertThat(probe.events())
                    .extracting(event -> ((ScenarioEvent.RuleArmed) event).ruleId().value())
                    .containsExactly("first", "second");
        }
    }

    @Test
    default void sequencesStartAtOneAreGapFreeAndStrictlyIncreasing() {
        assumeAdvertised(CoreCapabilities.OBSERVATION);
        requireArming();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            armRules(session, "r", 5);

            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.startOfSession());

            assertThat(probe.awaitEvents(5, observationTimeout())).isTrue();
            assertThat(probe.events()).extracting(ScenarioEvent::sequence).containsExactly(1L, 2L, 3L, 4L, 5L);
        }
    }

    @Test
    default void aLiveSubscriptionSeesOnlyWhatIsRecordedAfterItWasEstablished() {
        assumeAdvertised(CoreCapabilities.OBSERVATION);
        requireArming();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            session.faults().arm(ContractSamples.faultRule("before"));
            ObservationProbe live = ObservationProbe.subscribe(session, ReplayPosition.live());
            session.faults().arm(ContractSamples.faultRule("after"));

            assertThat(live.awaitEvents(1, observationTimeout())).isTrue();
            assertThat(live.events()).hasSize(1);
            assertThat(((ScenarioEvent.RuleArmed) live.events().get(0)).ruleId().value()).isEqualTo("after");
        }
    }

    @Test
    default void anEvictedPositionFailsAtOnceAndNeverStartsFromTheOldestRetained() {
        assumeAdvertised(CoreCapabilities.OBSERVATION);
        requireArming();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            armRules(session, "r", observationRetention() + 1);

            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.startOfSession());

            assertThat(probe.awaitEnd(observationTimeout())).isTrue();
            assertThat(probe.events()).as("nothing is delivered from a position that was evicted").isEmpty();
            assertThat(probe.error().orElseThrow(() -> new AssertionError("the subscription did not fail")))
                    .isInstanceOfSatisfying(BackendError.ObservationLost.class, lost -> {
                assertThat(lost.requested()).isEqualTo(1);
                assertThat(lost.oldestRetained()).isGreaterThan(1);
            });
        }
    }

    @Test
    default void aLossFailsOnlyTheAffectedSubscription() {
        assumeAdvertised(CoreCapabilities.OBSERVATION);
        requireArming();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe unaffected = ObservationProbe.subscribe(session, ReplayPosition.live());
            int total = observationRetention() + 1;
            armRules(session, "r", total);

            ObservationProbe lost = ObservationProbe.subscribe(session, ReplayPosition.startOfSession());

            assertThat(lost.awaitEnd(observationTimeout())).isTrue();
            assertThat(lost.error()).containsInstanceOf(BackendError.ObservationLost.class);
            assertThat(unaffected.awaitEvents(total, observationTimeout())).isTrue();
            assertThat(unaffected.error()).isEmpty();
            assertThat(unaffected.events()).extracting(ScenarioEvent::sequence).isSorted().doesNotHaveDuplicates();
        }
    }

    @Test
    default void aSubscriberThatFallsBehindFailsAtTheEvictedEventAndIsNeverHandedALaterOne() {
        assumeAdvertised(CoreCapabilities.OBSERVATION);
        requireArming();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            session.faults().arm(ContractSamples.faultRule("first"));
            ObservationProbe slow = ObservationProbe.subscribe(session, ReplayPosition.startOfSession(), 1);
            assertThat(slow.awaitEvents(1, observationTimeout())).isTrue();

            armRules(session, "r", observationRetention() + 1);
            slow.request(Long.MAX_VALUE);

            assertThat(slow.awaitEnd(observationTimeout())).isTrue();
            assertThat(slow.events()).extracting(ScenarioEvent::sequence).containsExactly(1L);
            assertThat(slow.error().orElseThrow(() -> new AssertionError("the subscription did not fail")))
                    .isInstanceOfSatisfying(BackendError.ObservationLost.class, lost ->
                    assertThat(lost.requested()).isEqualTo(2));
        }
    }

    @Test
    default void closingTheSessionDrainsWhatIsStillRetainedThenCompletes() {
        assumeAdvertised(CoreCapabilities.OBSERVATION);
        requireArming();

        ClusterSession session = createBackend().start(sampleSpec());
        armRules(session, "r", 3);
        ObservationProbe slow = ObservationProbe.subscribe(session, ReplayPosition.startOfSession(), 1);
        assertThat(slow.awaitEvents(1, observationTimeout())).isTrue();

        session.close();
        slow.request(Long.MAX_VALUE);

        assertThat(slow.awaitEnd(observationTimeout())).isTrue();
        assertThat(slow.error()).isEmpty();
        assertThat(slow.completed()).isTrue();
        List<Long> sequences = slow.events().stream().map(ScenarioEvent::sequence).toList();
        assertThat(sequences).containsExactly(1L, 2L, 3L);
    }

    @Test
    default void aNormalCompletionNeverConcealsAGap() {
        assumeAdvertised(CoreCapabilities.OBSERVATION);
        requireArming();

        ClusterSession session = createBackend().start(sampleSpec());
        session.faults().arm(ContractSamples.faultRule("first"));
        ObservationProbe slow = ObservationProbe.subscribe(session, ReplayPosition.startOfSession(), 1);
        assertThat(slow.awaitEvents(1, observationTimeout())).isTrue();
        armRules(session, "r", observationRetention() + 1);

        session.close();
        slow.request(Long.MAX_VALUE);

        assertThat(slow.awaitEnd(observationTimeout())).isTrue();
        assertThat(slow.completed()).as("closing must not complete a stream that missed events").isFalse();
        assertThat(slow.error()).containsInstanceOf(BackendError.ObservationLost.class);
    }
}
