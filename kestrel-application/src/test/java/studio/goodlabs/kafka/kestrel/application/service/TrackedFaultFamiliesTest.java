// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import studio.goodlabs.kafka.kestrel.application.port.in.ConnectionRuleHandle;
import studio.goodlabs.kafka.kestrel.application.port.in.FaultHandle;
import studio.goodlabs.kafka.kestrel.application.port.in.FaultLifecycle;
import studio.goodlabs.kafka.kestrel.application.port.in.FaultLifecycle.Scope;
import studio.goodlabs.kafka.kestrel.application.port.in.FaultWait;
import studio.goodlabs.kafka.kestrel.application.port.in.HoldHandle;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource;
import studio.goodlabs.kafka.kestrel.determinism.VirtualWaits;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.event.HoldCause;
import studio.goodlabs.kafka.kestrel.domain.event.HoldOutcome;
import studio.goodlabs.kafka.kestrel.domain.event.HoldState;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule;
import studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule.ConnectionAction;
import studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule.ConnectionSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import org.junit.jupiter.api.Tag;

/**
 * The tracked lifecycle as the one ordinary path of fault control (#525 S8): both rule families live in one ledger and one rule-id
 * namespace and are inventoried and disarmed by scope, a connection rule has a typed handle whose only evidence is a refusal, and a
 * hold is a handle of its own with an explicit outcome. Time is the test's: nothing sleeps.
 */
@Timeout(value = 60, unit = java.util.concurrent.TimeUnit.SECONDS)
@Tag("slice:S8")
class TrackedFaultFamiliesTest {

    private static final ClusterSpecification SPEC =
            new ClusterSpecification(1, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 7));
    private static final Duration LONG = Duration.ofSeconds(10);

    private final ManualTimeSource time = new ManualTimeSource();
    private final ScriptedCluster cluster = new ScriptedCluster(ScriptedCluster.WITH_HOLDS).onTime(time);
    private final ScriptedCluster.Session session = (ScriptedCluster.Session) cluster.start(SPEC);
    private final FaultLifecycle lifecycle = new SessionFaultLifecycle(session, Duration.ofSeconds(10), time);

    {
        cluster.stampArmings = true;
    }

    @AfterEach
    void release() {
        lifecycle.disarmAll();
        session.close();
    }

    private static FaultRule hold(String id) {
        return new FaultRule(new RuleId(id),
                RequestSelector.of(KnownKafkaIds.PRODUCE, "t", 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)),
                RequestPhase.BEFORE_APPLY, new RuleAction.HoldRequest());
    }

    private static FaultRule withhold(String id) {
        return new FaultRule(new RuleId(id),
                RequestSelector.of(KnownKafkaIds.PRODUCE, "t", 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)),
                RequestPhase.BEFORE_SEND, new RuleAction.WithholdResponse());
    }

    private static FaultRule disconnect(String id) {
        return new FaultRule(new RuleId(id),
                RequestSelector.of(KnownKafkaIds.PRODUCE, "t", 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)),
                RequestPhase.BEFORE_APPLY, new RuleAction.DisconnectConnection());
    }

    private static ConnectionRule refuse(String id) {
        return new ConnectionRule(new RuleId(id), ConnectionSelector.next(1), new ConnectionAction.Refuse());
    }

    private static ConnectionRule stop(String id) {
        return new ConnectionRule(
                new RuleId(id), ConnectionSelector.next(1), new ConnectionAction.StopReading(Duration.ofSeconds(5)));
    }

    private void everythingRecordedIsDelivered() throws Exception {
        for (ScriptedCluster.Session each : cluster.sessions) {
            each.awaitQuiescent();
        }
    }

    // ---- the two families, one ledger ------------------------------------------------------------------------------

    @Test
    void aConnectionRuleIsArmedThroughTheLifecycleAndTrackedInItsOwnScope() {
        ConnectionRuleHandle handle = lifecycle.arm(refuse("c"));
        FaultHandle request = lifecycle.arm(disconnect("r"));

        assertThat(handle.id()).isEqualTo(new RuleId("c"));
        assertThat(handle.state()).isEqualTo(ConnectionRuleHandle.State.ARMED);
        assertThat(handle.replayCursor()).isPresent();
        assertThat(lifecycle.armed(Scope.CONNECTION_RULES)).containsExactly(new RuleId("c"));
        assertThat(lifecycle.armed(Scope.REQUEST_RULES)).containsExactly(request.id());
        assertThat(lifecycle.armed()).containsExactlyInAnyOrder(new RuleId("c"), new RuleId("r"));
        assertThat(session.armedConnectionRules()).containsExactly(new RuleId("c"));
    }

    @Test
    void disarmAllOfAScopeLeavesTheOtherFamilyArmedAndAllLeavesNothing() {
        lifecycle.arm(refuse("c"));
        lifecycle.arm(disconnect("r"));

        FaultLifecycle.DisarmReport requestOnly = lifecycle.disarmAll(Scope.REQUEST_RULES);
        assertThat(requestOnly.clean()).isTrue();
        assertThat(requestOnly.disarmed()).containsExactly(new RuleId("r"));
        assertThat(session.armedConnectionRules()).as("a connection rule stays armed").containsExactly(new RuleId("c"));
        assertThat(lifecycle.armed(Scope.CONNECTION_RULES)).containsExactly(new RuleId("c"));

        lifecycle.arm(disconnect("r2"));
        FaultLifecycle.DisarmReport connectionOnly = lifecycle.disarmAll(Scope.CONNECTION_RULES);
        assertThat(connectionOnly.disarmed()).containsExactly(new RuleId("c"));
        assertThat(session.armedConnectionRules()).isEmpty();
        assertThat(session.armedRules()).as("a request rule stays armed").containsExactly(new RuleId("r2"));

        lifecycle.arm(refuse("c2"));
        FaultLifecycle.DisarmReport all = lifecycle.disarmAll(Scope.ALL);
        assertThat(all.clean()).isTrue();
        assertThat(all.disarmed()).containsExactlyInAnyOrder(new RuleId("r2"), new RuleId("c2"));
        assertThat(lifecycle.armed()).isEmpty();
        assertThat(session.armedRules()).isEmpty();
        assertThat(session.armedConnectionRules()).isEmpty();
    }

    @Test
    void aRuleIdIsOneNamespaceAcrossTheFamiliesInBothDirections() {
        lifecycle.arm(refuse("same"));
        assertThatThrownBy(() -> lifecycle.arm(disconnect("same")))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("already armed");
        lifecycle.disarmAll();

        lifecycle.arm(disconnect("same"));
        assertThatThrownBy(() -> lifecycle.arm(refuse("same")))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("already armed");
        assertThatThrownBy(() -> lifecycle.arm(stop("same")))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("already armed");
    }

    @Test
    void aConnectionRuleThatCannotBeDisarmedIsReportedAsResidualOfItsScopeAndNeverAbandoned() {
        lifecycle.arm(refuse("c"));
        cluster.failDisarm = true;

        FaultLifecycle.DisarmReport report = lifecycle.disarmAll(Scope.CONNECTION_RULES);

        assertThat(report.clean()).isFalse();
        assertThat(report.residual()).containsOnlyKeys(new RuleId("c"));
        assertThat(lifecycle.armed(Scope.CONNECTION_RULES)).containsExactly(new RuleId("c"));
        assertThat(lifecycle.armed(Scope.REQUEST_RULES)).isEmpty();

        cluster.failDisarm = false;
        assertThat(lifecycle.disarmAll(Scope.CONNECTION_RULES).clean()).isTrue();
        assertThat(session.armedConnectionRules()).isEmpty();
    }

    @Test
    void aConnectionRuleArmThatThrowsIsAnEffectUnknownReconciledByDisarmOfItsId() {
        cluster.installThenFailArmOf = "c";

        assertThatThrownBy(() -> lifecycle.arm(refuse("c"))).isInstanceOf(BackendError.TransportFailure.class);

        assertThat(session.armedConnectionRules()).as("the backend installed it, so the lifecycle disarmed it").isEmpty();
        assertThat(lifecycle.armed()).isEmpty();
    }

    // ---- the handle of a connection rule ---------------------------------------------------------------------------

    @Test
    void disarmingTheHandleRemovesTheRuleOnceAndIsIdempotent() {
        ConnectionRuleHandle handle = lifecycle.arm(refuse("c"));

        handle.disarm();
        handle.close();

        assertThat(handle.state()).isEqualTo(ConnectionRuleHandle.State.DISARMED);
        assertThat(session.armedConnectionRules()).isEmpty();
        assertThat(lifecycle.armed(Scope.CONNECTION_RULES)).isEmpty();
        // The id can be armed again once disarmed.
        assertThat(lifecycle.arm(refuse("c")).state()).isEqualTo(ConnectionRuleHandle.State.ARMED);
    }

    @Test
    void aRefusalThatPrecededTheWaitIsFoundFromTheArmingCursor() throws Exception {
        ConnectionRuleHandle handle = lifecycle.arm(refuse("c"));
        session.refuseConnection(new RuleId("c"));
        everythingRecordedIsDelivered();

        FaultWait wait = handle.waitRefused(LONG);

        assertThat(wait).isInstanceOfSatisfying(FaultWait.Fired.class, fired ->
                assertThat(fired.event()).isInstanceOfSatisfying(ScenarioEvent.ConnectionClosed.class, closed ->
                        assertThat(closed.reason())
                                .isEqualTo(studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason.REFUSED)));
    }

    @Test
    void aWaitForARefusalThatNeverHappenedTimesOutExactlyAtItsBoundAndIsNotProofOfAbsence() throws Exception {
        ConnectionRuleHandle handle = lifecycle.arm(refuse("c"));
        everythingRecordedIsDelivered();

        FaultWait wait = VirtualWaits.endingExactlyAt(time, Duration.ofSeconds(3), () -> handle.waitRefused(Duration.ofSeconds(3)));

        assertThat(wait).isInstanceOf(FaultWait.TimedOut.class);
    }

    @Test
    void aWaitOnARuleThatLeavesNoEvidenceIsRefusedBecauseSilenceWouldReadAsAbsence() {
        ConnectionRuleHandle handle = lifecycle.arm(stop("s"));

        assertThatThrownBy(() -> handle.waitRefused(LONG))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("refuse");
    }

    @Test
    void aWaitWithoutObservationIsRefusedNotAnsweredFromNothing() {
        cluster.noCursor = true;
        ConnectionRuleHandle handle = lifecycle.arm(refuse("c"));

        assertThat(handle.replayCursor()).isEmpty();
        assertThatThrownBy(() -> handle.waitRefused(LONG)).isInstanceOf(BackendError.CapabilityMissing.class);
    }

    // ---- the hold handle -------------------------------------------------------------------------------------------

    @Test
    void awaitHeldReturnsTheHoldOfARequestHoldWithItsRequestAndReleasesItWithAnExplicitOutcome() {
        FaultHandle rule = lifecycle.arm(hold("h"));
        session.request(KnownKafkaIds.PRODUCE, "t", 0);

        Optional<HoldHandle> held = lifecycle.awaitHeld(rule, LONG);

        assertThat(held).isPresent();
        HoldHandle hold = held.get();
        assertThat(hold.rule()).isEqualTo(new RuleId("h"));
        assertThat(hold.holdId()).as("a request hold is named by the trace only when it resolves").isEmpty();
        HoldOutcome outcome = hold.release();
        assertThat(outcome.request()).isEqualTo(hold.request());
        assertThat(outcome.state()).isEqualTo(HoldState.RELEASED);
        assertThat(outcome.cause()).isEqualTo(HoldCause.RELEASE_REQUESTED);
        assertThat(hold.release()).as("repeatable").isEqualTo(outcome);
        assertThat(hold.waitResolved(LONG)).isInstanceOfSatisfying(FaultWait.Fired.class, fired ->
                assertThat(fired.event()).isInstanceOf(ScenarioEvent.RequestHoldResolved.class));
    }

    @Test
    void aWithheldResponseNamesItsConcreteHoldIdAsSoonAsItIsWithheld() {
        FaultHandle rule = lifecycle.arm(withhold("w"));
        session.request(KnownKafkaIds.PRODUCE, "t", 0);

        HoldHandle hold = lifecycle.awaitHeld(rule, LONG).orElseThrow();

        assertThat(hold.holdId()).isPresent();
        HoldOutcome outcome = hold.release();
        assertThat(outcome.hold()).isEqualTo(hold.holdId().orElseThrow());
    }

    @Test
    void aHoldHasItsOwnLifetimeDisarmingTheRuleNeverReleasesIt() {
        FaultHandle rule = lifecycle.arm(hold("h"));
        session.request(KnownKafkaIds.PRODUCE, "t", 0);
        HoldHandle hold = lifecycle.awaitHeld(rule, LONG).orElseThrow();

        rule.disarm();

        assertThat(session.holdOutcomes()).as("still held: a disarm never releases").containsExactly((HoldOutcome) null);
        assertThatThrownBy(hold::release).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void aLostConnectionDiscardsTheHoldAndItsWaitReportsTheDiscard() {
        FaultHandle rule = lifecycle.arm(hold("h"));
        session.request(KnownKafkaIds.PRODUCE, "t", 0);
        HoldHandle hold = lifecycle.awaitHeld(rule, LONG).orElseThrow();

        session.loseConnection();

        assertThat(hold.waitResolved(LONG)).isInstanceOfSatisfying(FaultWait.Fired.class, fired ->
                assertThat(((ScenarioEvent.RequestHoldResolved) fired.event()).state()).isEqualTo(HoldState.DISCARDED));
        assertThat(hold.release().state()).as("a release after a discard returns the discard").isEqualTo(HoldState.DISCARDED);
    }

    @Test
    void awaitHeldIsEmptyWhenNothingWasHeldWithinTheBoundAndAHandleOfAnotherLifecycleIsRefused() throws Exception {
        FaultHandle rule = lifecycle.arm(hold("h"));
        everythingRecordedIsDelivered();

        Optional<HoldHandle> held = VirtualWaits.endingExactlyAt(time, Duration.ofSeconds(2), () -> lifecycle.awaitHeld(rule, Duration.ofSeconds(2)));
        assertThat(held).isEmpty();

        FaultLifecycle other = new SessionFaultLifecycle(session, Duration.ofSeconds(10), time);
        assertThatThrownBy(() -> other.awaitHeld(rule, LONG)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> lifecycle.awaitHeld(lifecycle.arm(disconnect("d")), LONG)).isInstanceOf(IllegalStateException.class);
    }
}
