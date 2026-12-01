// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionId;
import studio.goodlabs.kafka.kestrel.domain.event.EventTrace;
import studio.goodlabs.kafka.kestrel.domain.event.HoldCause;
import studio.goodlabs.kafka.kestrel.domain.event.HoldId;
import studio.goodlabs.kafka.kestrel.domain.event.HoldOutcome;
import studio.goodlabs.kafka.kestrel.domain.event.HoldState;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.ResponseDelivery;
import studio.goodlabs.kafka.kestrel.domain.event.ResponseDelivery.Attempt;
import studio.goodlabs.kafka.kestrel.domain.event.ResponseDelivery.Outcome;
import studio.goodlabs.kafka.kestrel.domain.event.ResponseDelivery.PeerClose;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultCapabilities;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;

/**
 * Proves the retention of a withheld response across the peer's close (ADR-0015 amendment, "retention across a peer
 * close", #56): {@code fault.before-send.withhold.api-N.survive-peer-close}, advertised only with the evidence that makes it
 * attributable and {@code observation.field.response-released.delivery}.
 *
 * <p>By default a lost connection discards a response hold and nothing is written (section 3a, proven by {@link
 * HoldContract}; the first test here is that same stimulus as the negative control). A rule that asks for retention changes only
 * what the peer's close means to its hold. The peer is a raw endpoint that decides how it ends ({@link RetentionTraffic}), and
 * every claim is read from the delivery record and the trace, never inferred:
 *
 * <ul>
 *   <li>released before any close: {@code WRITTEN}, the peer reads the answer, the release is recorded before the response;
 *   <li>after a FIN, or a half close: the close is recorded when it is seen and resolves nothing; a release is
 *       {@code PEER_CLOSED(FIN)} with the attempt recorded and <em>no delivery claimed</em> (no {@code ResponseWritten}, the request
 *       positively never answered), whatever a half-closed peer may read;
 *   <li>after an RST: {@code PEER_CLOSED(RST)} and nothing attempted;
 *   <li>the backend's own socket failing: {@code WRITE_FAILED} with the class of the error, never {@code PEER_CLOSED};
 *   <li>the close of the session discards the retained response ({@code SESSION_CLOSED}); the retention bound discards it
 *       ({@code RETENTION_EXPIRED}) and a later release returns the same discard; a retention past the limit is refused
 *       naming it; a repeated release returns the established outcome with its delivery;
 *   <li>a release raced against a close, repeated: exactly one resolution each, {@code WRITTEN} only with its
 *       {@code ResponseWritten}, and never a {@code ResponseWritten} after the close of its connection.
 * </ul>
 */
public interface RetainedResponseContract extends ObservationFixture {

    Pattern SURVIVE = Pattern.compile("fault\\.before-send\\.withhold\\.api-(\\d+)\\.survive-peer-close");

    /** The retention bound of the tests that never wait for it: long enough never to be reached, short enough to be cheap on a failure. */
    Duration BOUND = Duration.ofSeconds(30);
    /** The bound of the test that waits for it. Two clocks are read: nothing is claimed to the millisecond. */
    Duration SHORT_BOUND = Duration.ofMillis(700);
    Duration TOLERANCE = Duration.ofMillis(60);
    /** How long a test waits to be sure that something that must not happen has not. */
    Duration QUIET = Duration.ofMillis(300);

    String GROUP = OffsetCommitFaultContract.GROUP;

    /** Whether {@code capability} is a retention cell or the delivery field this contract proves. */
    static boolean isRetentionId(CapabilityId capability) {
        return SURVIVE.matcher(capability.value()).matches()
                || capability.equals(ObservationCapabilities.RESPONSE_RELEASED_DELIVERY);
    }

    /** The peer a backend's test class supplies; absent when it has none, and then the contract fails if a retention is advertised. */
    default Optional<RetentionTraffic> retentionTraffic() {
        return Optional.empty();
    }

    /** How many releases raced against a close; clamped to what the recorder retains. */
    default int retentionRaceRounds() {
        return 100;
    }

    private RetentionTraffic requireRetentionTraffic() {
        return retentionTraffic().orElseThrow(() -> new AssertionError("the backend advertises a retention across the peer's close "
                + "but its test class supplies no RetentionTraffic to prove it"));
    }

    private Set<Integer> apis() {
        Set<Integer> apis = new TreeSet<>();
        for (CapabilityId id : createBackend().capabilities().supported()) {
            Matcher m = SURVIVE.matcher(id.value());
            if (m.matches()) {
                apis.add(Integer.parseInt(m.group(1)));
            }
        }
        return apis;
    }

    private static RequestSelector selector(int api) {
        if (api == KnownKafkaIds.PRODUCE.value()) {
            return RequestSelector.of(KnownKafkaIds.PRODUCE, OffsetCommitFaultContract.PARTITION.topic(),
                    OffsetCommitFaultContract.PARTITION.partition(), new Occurrence(1, OccurrenceScope.TOPIC_PARTITION));
        }
        if (api == KnownKafkaIds.OFFSET_COMMIT.value()) {
            return new RequestSelector(KnownKafkaIds.OFFSET_COMMIT, Optional.of(OffsetCommitFaultContract.PARTITION.topic()),
                    Optional.of(OffsetCommitFaultContract.PARTITION.partition()), Optional.of(GROUP),
                    new Occurrence(1, OccurrenceScope.CLUSTER));
        }
        return new RequestSelector(new KafkaApiKey((short) api), Optional.empty(), Optional.empty(), Optional.empty(),
                new Occurrence(1, OccurrenceScope.CLUSTER));
    }

    private static FaultRule retaining(int api, String id, Duration bound) {
        return new FaultRule(new RuleId(id), selector(api), RequestPhase.BEFORE_SEND,
                RuleAction.WithholdResponse.retainingOnPeerClose(bound));
    }

    private static FaultRule plain(int api, String id) {
        return new FaultRule(new RuleId(id), selector(api), RequestPhase.BEFORE_SEND, new RuleAction.WithholdResponse());
    }

    /** The evidence a retention is attributable by, required before the claim is tested. */
    private void requireEvidence(int api) {
        requireObservation();
        requireArming();
        Set<CapabilityId> have = createBackend().capabilities().supported();
        List<CapabilityId> needed = List.of(
                ObservationCapabilities.FAULT_APPLIED,
                ObservationCapabilities.REQUEST_OBSERVED,
                ObservationCapabilities.RULE_MATCHED,
                ObservationCapabilities.REQUEST_CONNECTION,
                ObservationCapabilities.RESPONSE_WITHHELD,
                ObservationCapabilities.RESPONSE_RELEASED,
                ObservationCapabilities.REQUEST_HOLD_RESOLVED,
                ObservationCapabilities.CONNECTION_CLOSED,
                ObservationCapabilities.CONNECTION_CLOSED_CONNECTION,
                ObservationCapabilities.RESPONSE_RELEASED_DELIVERY,
                new CapabilityId("fault.before-send.withhold.api-" + api + ".signal"));
        assertThat(needed.stream().filter(c -> !have.contains(c)).toList())
                .as("a retention on API %d is advertised only together with the evidence that makes it attributable: the events that "
                        + "record the hold, the close of the peer and the delivery, and the signal cell of the API", api)
                .isEmpty();
    }

    private <T extends ScenarioEvent> T await(ObservationProbe probe, Class<T> type, String what) {
        return probe.awaitFirst(type, observationTimeout()).orElseThrow(() -> new AssertionError(
                what + ": " + type.getSimpleName() + " was never recorded; trace: " + probe.events()));
    }

    /** One retained response: its peer, the rule, and the events that establish the hold. */
    final class Retained {
        final RetentionTraffic.RetainedPeer peer;
        final FaultRule rule;
        final ScenarioEvent.ResponseWithheld withheld;
        final ConnectionId connection;

        Retained(ClusterSession session, ObservationProbe probe, RetentionTraffic traffic, int api, FaultRule rule, Duration timeout) {
            session.faults().arm(rule);
            this.peer = traffic.start(session, api);
            this.rule = rule;
            // The probe may be shared by several rounds of a test: the withholding awaited is the one of this rule, never an earlier round's.
            this.withheld = probe.awaitFirst(ScenarioEvent.ResponseWithheld.class, w -> w.ruleId().equals(rule.id()), timeout).orElseThrow(() -> new AssertionError(
                    api + ": the withholding of " + rule.id() + " was never recorded; trace: " + probe.events()));
            ScenarioEvent.RequestObserved request = probe.events().stream()
                    .filter(e -> e instanceof ScenarioEvent.RequestObserved r && r.requestId().equals(withheld.requestId()))
                    .map(e -> (ScenarioEvent.RequestObserved) e)
                    .findFirst()
                    .orElseThrow(() -> new AssertionError("the withheld request was never observed: " + probe.events()));
            this.connection = request.connection().orElseThrow(() -> new AssertionError("the request names no connection"));
        }

        /** Waits until the backend has recorded the close of this peer: the witness that it observed it. */
        void awaitCloseRecorded(ObservationProbe probe, Duration timeout) {
            assertThat(probe.awaitMatching(events -> events.stream().anyMatch(this::isMyClose), timeout))
                    .as("the close of the peer is recorded when it is seen; trace: %s", probe.events()).isTrue();
        }

        boolean isMyClose(ScenarioEvent e) {
            return e instanceof ScenarioEvent.ConnectionClosed c && c.connection().equals(Optional.of(connection));
        }
    }

    private static boolean hasResponseFor(List<ScenarioEvent> events, RequestId request) {
        return events.stream().anyMatch(e -> e instanceof ScenarioEvent.ResponseWritten w && w.requestId().equals(request));
    }

    private static List<ScenarioEvent.ResponseReleased> releases(List<ScenarioEvent> events) {
        return events.stream().filter(e -> e instanceof ScenarioEvent.ResponseReleased)
                .map(e -> (ScenarioEvent.ResponseReleased) e).toList();
    }

    private void assertIntact(ObservationProbe probe) {
        ObservationAsserts.assertOrderAndCausality(probe.events());
        // Refuses a ResponseWritten after the close of its connection and a ResponseWritten for a response whose write was not recorded as WRITTEN.
        ObservationAsserts.validTrace(probe.events());
    }

    private static ResponseDelivery deliveryOf(HoldOutcome outcome) {
        return outcome.delivery().orElseThrow(() -> new AssertionError("a retained response that was released carries its delivery: " + outcome));
    }

    // ------------------------------------------------------------------------------------------------------

    @Test
    default void withoutRetentionAPeerCloseStillDiscardsTheResponseAndTheReleaseClaimsNoDelivery() {
        Set<Integer> apis = apis();
        Assumptions.assumeFalse(apis.isEmpty(), "no retention across the peer's close is advertised");
        for (int api : apis) {
            requireEvidence(api);
            RetentionTraffic traffic = requireRetentionTraffic();
            FaultRule rule = plain(api, "plain-" + api);
            try (ClusterSession session = createBackend().start(sampleSpec())) {
                ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.startOfSession());
                Retained held = new Retained(session, probe, traffic, api, rule, observationTimeout());

                held.peer.close();

                ScenarioEvent.ResponseReleased dropped = await(probe, ScenarioEvent.ResponseReleased.class, api + ": the default drop");
                assertThat(dropped.state()).as("%d: the default of section 3a: a lost connection discards", api).isEqualTo(HoldState.DISCARDED);
                assertThat(dropped.cause()).isEqualTo(HoldCause.CONNECTION_LOST);
                assertThat(dropped.delivery()).as("%d: a hold that was not retained claims nothing about a write", api).isEmpty();
                List<HoldOutcome> late = session.faults().release(rule.id());
                assertThat(late).singleElement().satisfies(o -> {
                    assertThat(o.state()).isEqualTo(HoldState.DISCARDED);
                    assertThat(o.delivery()).isEmpty();
                });
                assertThat(hasResponseFor(probe.events(), dropped.requestId())).isFalse();
                assertIntact(probe);
            }
        }
    }

    @Test
    default void aRetainedResponseReleasedBeforeAnyCloseIsWrittenAndThePeerReadsIt() {
        Set<Integer> apis = apis();
        Assumptions.assumeFalse(apis.isEmpty(), "no retention across the peer's close is advertised");
        for (int api : apis) {
            requireEvidence(api);
            RetentionTraffic traffic = requireRetentionTraffic();
            FaultRule rule = retaining(api, "retain-" + api, BOUND);
            assertThat(FaultCapabilities.required(rule).stream().map(CapabilityId::value))
                    .contains("fault.before-send.withhold.api-" + api + ".survive-peer-close");
            try (ClusterSession session = createBackend().start(sampleSpec())) {
                ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.startOfSession());
                Retained held = new Retained(session, probe, traffic, api, rule, observationTimeout());
                assertThat(held.peer.awaitAnswer(QUIET)).as("%d: the peer sees nothing of a withheld response", api).isFalse();

                List<HoldOutcome> first = session.faults().release(rule.id());
                List<HoldOutcome> second = session.faults().release(rule.id());

                assertThat(first).as("%d: one hold, released", api).singleElement().satisfies(o -> {
                    assertThat(o.state()).isEqualTo(HoldState.RELEASED);
                    assertThat(o.cause()).isEqualTo(HoldCause.RELEASE_REQUESTED);
                    assertThat(o.hold()).isEqualTo(held.withheld.holdId());
                    assertThat(deliveryOf(o)).as("no close was observed and the socket accepted every byte").isEqualTo(
                            new ResponseDelivery(Outcome.WRITTEN, Optional.empty(), Attempt.ACCEPTED, Optional.empty()));
                });
                assertThat(second).as("%d: a repeated release returns the established outcome with its delivery", api).isEqualTo(first);
                assertThat(held.peer.awaitAnswer(observationTimeout())).as("%d: the peer reads the answer", api).isTrue();

                ScenarioEvent.ResponseReleased released = await(probe, ScenarioEvent.ResponseReleased.class, api + ": the release");
                assertThat(released.delivery()).as("%d: the event says what the release answer says", api).isEqualTo(first.get(0).delivery());
                assertThat(released.causedBy()).contains(held.withheld.eventId());
                if (createBackend().capabilities().supports(ObservationCapabilities.RESPONSE_WRITTEN)) {
                    assertThat(probe.awaitMatching(events -> hasResponseFor(events, released.requestId()), observationTimeout()))
                            .as("%d: a WRITTEN delivery has its ResponseWritten", api).isTrue();
                    ScenarioEvent.ResponseWritten written = probe.events().stream()
                            .filter(e -> e instanceof ScenarioEvent.ResponseWritten w && w.requestId().equals(released.requestId()))
                            .map(e -> (ScenarioEvent.ResponseWritten) e).findFirst().orElseThrow();
                    assertThat(written.sequence()).as("%d: the release is recorded before the response it released", api)
                            .isGreaterThan(released.sequence());
                }
                assertThat(releases(probe.events())).as("%d: exactly one resolution", api).hasSize(1);
                assertIntact(probe);
            }
        }
    }

    @Test
    default void aReleaseAfterThePeerClosedInOrderIsPeerClosedFinWithTheAttemptRecordedAndNoDeliveryClaimed() {
        Set<Integer> apis = apis();
        Assumptions.assumeFalse(apis.isEmpty(), "no retention across the peer's close is advertised");
        for (int api : apis) {
            requireEvidence(api);
            RetentionTraffic traffic = requireRetentionTraffic();
            FaultRule rule = retaining(api, "fin-" + api, BOUND);
            try (ClusterSession session = createBackend().start(sampleSpec())) {
                ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.startOfSession());
                Retained held = new Retained(session, probe, traffic, api, rule, observationTimeout());

                held.peer.close();
                held.awaitCloseRecorded(probe, observationTimeout());
                assertThat(releases(probe.events())).as("%d: the close of the peer alone resolves nothing", api).isEmpty();

                List<HoldOutcome> first = session.faults().release(rule.id());
                List<HoldOutcome> again = session.faults().release(rule.id());

                assertThat(first).singleElement().satisfies(o -> {
                    assertThat(o.state()).as("released: the response left the hold, which says nothing of delivery").isEqualTo(HoldState.RELEASED);
                    ResponseDelivery d = deliveryOf(o);
                    assertThat(d.outcome()).as("%d: the peer had closed before the write began", api).isEqualTo(Outcome.PEER_CLOSED);
                    assertThat(d.peerClose()).contains(PeerClose.FIN);
                    assertThat(d.attempt()).as("%d: after a FIN the write is attempted and recorded as an attempt", api)
                            .isIn(Attempt.ACCEPTED, Attempt.FAILED);
                    assertThat(d.claimsWrite()).as("%d: no delivery is claimed on a connection whose close was observed first", api).isFalse();
                });
                assertThat(again).as("%d: a repeated release returns the established outcome", api).isEqualTo(first);
                ScenarioEvent.ResponseReleased released = await(probe, ScenarioEvent.ResponseReleased.class, api + ": the release");
                assertThat(released.delivery()).isEqualTo(first.get(0).delivery());
                assertThat(hasResponseFor(probe.events(), released.requestId()))
                        .as("%d: no ResponseWritten: no write of the response is claimed", api).isFalse();
                assertThat(ObservationAsserts.validTrace(probe.events()).request(released.requestId()).orElseThrow().neverAnswered())
                        .as("%d: positive evidence that nothing was written, even in a live prefix", api).contains(true);
                assertThat(releases(probe.events())).as("%d: exactly one resolution", api).hasSize(1);
                assertIntact(probe);
            }
        }
    }

    @Test
    default void aHalfClosedPeerIsReadAsAClosePeerAndWhatItReadsIsNeverClaimedAsDelivered() {
        Set<Integer> apis = apis();
        Assumptions.assumeFalse(apis.isEmpty(), "no retention across the peer's close is advertised");
        for (int api : apis) {
            requireEvidence(api);
            RetentionTraffic traffic = requireRetentionTraffic();
            FaultRule rule = retaining(api, "half-" + api, BOUND);
            try (ClusterSession session = createBackend().start(sampleSpec())) {
                ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.startOfSession());
                Retained held = new Retained(session, probe, traffic, api, rule, observationTimeout());

                held.peer.halfClose();
                held.awaitCloseRecorded(probe, observationTimeout());
                List<HoldOutcome> released = session.faults().release(rule.id());

                assertThat(released).singleElement().satisfies(o -> {
                    ResponseDelivery d = deliveryOf(o);
                    assertThat(d.outcome()).as("%d: the backend reads the same end of stream for a half close", api).isEqualTo(Outcome.PEER_CLOSED);
                    assertThat(d.peerClose()).contains(PeerClose.FIN);
                    assertThat(d.attempt()).isNotEqualTo(Attempt.NOT_ATTEMPTED);
                });
                held.peer.awaitAnswer(QUIET); // whether bytes reached a half-closed peer is its own business: the outcome stays PEER_CLOSED
                ScenarioEvent.ResponseReleased event = await(probe, ScenarioEvent.ResponseReleased.class, api + ": the release");
                assertThat(event.delivery().orElseThrow().claimsWrite()).isFalse();
                assertThat(hasResponseFor(probe.events(), event.requestId()))
                        .as("%d: whatever the peer read, the backend claims no delivery", api).isFalse();
                assertIntact(probe);
            }
        }
    }

    @Test
    default void aReleaseAfterThePeerResetIsPeerClosedRstAndNothingIsAttempted() {
        Set<Integer> apis = apis();
        Assumptions.assumeFalse(apis.isEmpty(), "no retention across the peer's close is advertised");
        for (int api : apis) {
            requireEvidence(api);
            RetentionTraffic traffic = requireRetentionTraffic();
            FaultRule rule = retaining(api, "rst-" + api, BOUND);
            try (ClusterSession session = createBackend().start(sampleSpec())) {
                ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.startOfSession());
                Retained held = new Retained(session, probe, traffic, api, rule, observationTimeout());

                held.peer.reset();
                held.awaitCloseRecorded(probe, observationTimeout());
                List<HoldOutcome> released = session.faults().release(rule.id());

                assertThat(released).singleElement().satisfies(o -> {
                    ResponseDelivery d = deliveryOf(o);
                    assertThat(d.outcome()).isEqualTo(Outcome.PEER_CLOSED);
                    assertThat(d.peerClose()).as("%d: a reset is a reset", api).contains(PeerClose.RST);
                    assertThat(d.attempt()).as("%d: a reset connection is never written to", api).isEqualTo(Attempt.NOT_ATTEMPTED);
                });
                ScenarioEvent.ResponseReleased event = await(probe, ScenarioEvent.ResponseReleased.class, api + ": the release");
                assertThat(hasResponseFor(probe.events(), event.requestId())).isFalse();
                assertThat(held.peer.answered()).as("%d: the reset peer reads nothing", api).isFalse();
                assertIntact(probe);
            }
        }
    }

    @Test
    default void aWriteThatFailsOnTheBackendsOwnSocketIsWriteFailedAndNeverAPeerClose() {
        Set<Integer> apis = apis();
        Assumptions.assumeFalse(apis.isEmpty(), "no retention across the peer's close is advertised");
        for (int api : apis) {
            requireEvidence(api);
            RetentionTraffic traffic = requireRetentionTraffic();
            FaultRule rule = retaining(api, "fail-" + api, BOUND);
            try (ClusterSession session = createBackend().start(sampleSpec())) {
                ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.startOfSession());
                Retained held = new Retained(session, probe, traffic, api, rule, observationTimeout());

                held.peer.failBackendWrite(session);
                List<HoldOutcome> released = session.faults().release(rule.id());

                assertThat(released).singleElement().satisfies(o -> {
                    assertThat(o.state()).isEqualTo(HoldState.RELEASED);
                    ResponseDelivery d = deliveryOf(o);
                    assertThat(d.outcome()).as("%d: no close of the peer was observed: the backend's own socket failed", api)
                            .isEqualTo(Outcome.WRITE_FAILED);
                    assertThat(d.peerClose()).isEmpty();
                    assertThat(d.errorClass()).as("%d: the class of the error is recorded", api).isPresent();
                });
                ScenarioEvent.ResponseReleased event = await(probe, ScenarioEvent.ResponseReleased.class, api + ": the release");
                assertThat(event.delivery()).isEqualTo(released.get(0).delivery());
                assertThat(hasResponseFor(probe.events(), event.requestId()))
                        .as("%d: a failed write is not a response written", api).isFalse();
                assertThat(ObservationAsserts.validTrace(probe.events()).request(event.requestId()).orElseThrow().neverAnswered()).contains(true);
                assertIntact(probe);
            }
        }
    }

    @Test
    default void closingTheSessionDiscardsARetainedResponseWritesNothingAndRecordsItBeforeTheStreamEnds() {
        Set<Integer> apis = apis();
        Assumptions.assumeFalse(apis.isEmpty(), "no retention across the peer's close is advertised");
        for (int api : apis) {
            requireEvidence(api);
            RetentionTraffic traffic = requireRetentionTraffic();
            FaultRule rule = retaining(api, "close-" + api, BOUND);
            java.util.concurrent.atomic.AtomicBoolean closed = new java.util.concurrent.atomic.AtomicBoolean();
            ClusterSession session = createBackend().start(sampleSpec());
            try {
                ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.startOfSession());
                Retained held = new Retained(session, probe, traffic, api, rule, observationTimeout());
                held.peer.close();
                held.awaitCloseRecorded(probe, observationTimeout());

                session.close();
                closed.set(true);

                assertThat(probe.awaitEnd(observationTimeout())).as("%d: the stream ends once the session is closed", api).isTrue();
                assertThat(probe.error()).isEmpty();
                ScenarioEvent.ResponseReleased released = await(probe, ScenarioEvent.ResponseReleased.class, api + ": the discard");
                assertThat(released.state()).as("%d: closing discards what nobody released", api).isEqualTo(HoldState.DISCARDED);
                assertThat(released.cause()).isEqualTo(HoldCause.SESSION_CLOSED);
                assertThat(released.delivery()).as("%d: nothing was written, so nothing is claimed", api).isEmpty();
                assertThat(hasResponseFor(probe.events(), released.requestId())).isFalse();
                assertThat(releases(probe.events())).hasSize(1);
                ObservationAsserts.validCompleteTrace(probe.events());
                ObservationAsserts.assertOrderAndCausality(probe.events());
            } finally {
                if (!closed.get()) {
                    session.close(); // a failed assertion must not leave the session, and what it scheduled, behind
                }
            }
        }
    }

    @Test
    default void theRetentionBoundDiscardsTheResponseAndALaterReleaseReturnsTheSameDiscard() {
        Set<Integer> apis = apis();
        Assumptions.assumeFalse(apis.isEmpty(), "no retention across the peer's close is advertised");
        for (int api : apis) {
            requireEvidence(api);
            RetentionTraffic traffic = requireRetentionTraffic();
            FaultRule rule = retaining(api, "bound-" + api, SHORT_BOUND);
            try (ClusterSession session = createBackend().start(sampleSpec())) {
                ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.startOfSession());
                Retained held = new Retained(session, probe, traffic, api, rule, observationTimeout());
                held.peer.close();
                held.awaitCloseRecorded(probe, observationTimeout());

                traffic.letPass(SHORT_BOUND); // a double that simulates time lets the bound pass; a real backend does it by itself
                ScenarioEvent.ResponseReleased dropped = await(probe, ScenarioEvent.ResponseReleased.class, api + ": the bound passes");

                assertThat(dropped.state()).as("%d: the response is dropped when the bound passes", api).isEqualTo(HoldState.DISCARDED);
                assertThat(dropped.cause()).isEqualTo(HoldCause.RETENTION_EXPIRED);
                assertThat(dropped.delivery()).isEmpty();
                assertThat(Duration.between(held.withheld.timestamp(), dropped.timestamp()))
                        .as("%d: not before its bound", api).isGreaterThanOrEqualTo(SHORT_BOUND.minus(TOLERANCE));
                List<HoldOutcome> late = session.faults().release(rule.id());
                assertThat(late).as("%d: a release after the bound returns the same discard", api).singleElement().satisfies(o -> {
                    assertThat(o.state()).isEqualTo(HoldState.DISCARDED);
                    assertThat(o.cause()).isEqualTo(HoldCause.RETENTION_EXPIRED);
                    assertThat(o.delivery()).isEmpty();
                });
                assertThat(hasResponseFor(probe.events(), dropped.requestId())).isFalse();
                assertThat(releases(probe.events())).as("%d: exactly one resolution", api).hasSize(1);
                assertIntact(probe);
            }
        }
    }

    @Test
    default void aRetentionPastTheLimitIsRefusedNamingTheLimitAndNeverDroppedSilently() {
        Set<Integer> apis = apis();
        Assumptions.assumeFalse(apis.isEmpty(), "no retention across the peer's close is advertised");
        int api = apis.iterator().next();
        requireEvidence(api);
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            for (int i = 0; i < 64; i++) {
                session.faults().arm(retaining(api, "limit-" + i, BOUND));
            }

            assertThatThrownBy(() -> session.faults().arm(retaining(api, "limit-64", BOUND)))
                    .as("the 65th retained response is refused, naming the limit")
                    .isInstanceOf(BackendError.class)
                    .hasMessageContaining("64");

            session.faults().disarm(new RuleId("limit-0"));
            session.faults().arm(retaining(api, "limit-again", BOUND));
        }
    }

    @Test
    default void aRetentionOnAnApiThatDoesNotAdvertiseItIsRefusedNamingTheExactId() {
        Set<Integer> apis = apis();
        Assumptions.assumeFalse(apis.isEmpty(), "no retention across the peer's close is advertised");
        int unadvertised = 37; // CreatePartitions: a withheld response is proven for no retention on it
        assertThat(apis).as("the API this test uses to prove a refusal must not advertise the cell").doesNotContain(unadvertised);
        FaultRule rule = retaining(unadvertised, "refused", BOUND);
        assertThat(FaultCapabilities.required(rule).stream().map(CapabilityId::value))
                .contains("fault.before-send.withhold.api-37.survive-peer-close");
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            assertThatThrownBy(() -> session.faults().arm(rule))
                    .isInstanceOfSatisfying(BackendError.CapabilityMissing.class, e -> assertThat(e.missing().stream().map(CapabilityId::value))
                            .as("the refusal names the id the backend lacks").contains("fault.before-send.withhold.api-37.survive-peer-close"));
        }
    }

    @Test
    @SuppressWarnings("try") // Explicit session close establishes the terminal evidence boundary before assertions.
    default void bothOrderedReleaseAndPeerCloseCasesHaveOneResolutionAndConsistentCompleteEvidence() {
        Set<Integer> apis = apis();
        Assumptions.assumeFalse(apis.isEmpty(), "no retention across the peer's close is advertised");
        for (int api : apis) {
            requireEvidence(api);
            RetentionTraffic traffic = requireRetentionTraffic();
            for (boolean closeFirst : List.of(false, true)) {
                FaultRule rule = retaining(api, "ordered-" + api + "-" + closeFirst, BOUND);
                try (ClusterSession session = createBackend().start(sampleSpec())) {
                    ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.startOfSession());
                    Retained held = new Retained(session, probe, traffic, api, rule, observationTimeout());
                    if (closeFirst) {
                        held.peer.close();
                        held.awaitCloseRecorded(probe, observationTimeout());
                    }
                    List<HoldOutcome> outcome = session.faults().release(rule.id());
                    assertThat(outcome).singleElement().satisfies(o -> {
                        assertThat(o.state()).isEqualTo(HoldState.RELEASED);
                        assertThat(o.hold()).isEqualTo(held.withheld.holdId());
                        assertThat(deliveryOf(o).outcome()).isEqualTo(closeFirst ? Outcome.PEER_CLOSED : Outcome.WRITTEN);
                    });
                    if (!closeFirst) {
                        assertThat(held.peer.awaitAnswer(observationTimeout())).isTrue();
                        held.peer.close();
                        held.awaitCloseRecorded(probe, observationTimeout());
                    }
                    session.close();
                    assertThat(probe.awaitEnd(observationTimeout())).isTrue();
                    assertThat(probe.error()).isEmpty();
                    List<ScenarioEvent> events = probe.events();
                    assertThat(releases(events)).singleElement().satisfies(e -> {
                        assertThat(e.holdId()).isEqualTo(held.withheld.holdId());
                        assertThat(e.delivery()).isEqualTo(outcome.get(0).delivery());
                        if (createBackend().capabilities().supports(ObservationCapabilities.RESPONSE_WRITTEN)) {
                            assertThat(hasResponseFor(events, e.requestId())).isEqualTo(!closeFirst);
                        }
                    });
                    ObservationAsserts.validCompleteTrace(events);
                    ObservationAsserts.assertOrderAndCausality(events);
                }
            }
        }
    }

    /** Separate stress coverage: the verdict is an invariant for either legal ordering, not a deliberate-flaw detector. */
    @SuppressWarnings("try") // Explicit close drains the observation stream; resource scope is the cleanup fallback.
    default void stressReleaseRacedAgainstPeerClose() {
        Set<Integer> apis = apis();
        Assumptions.assumeFalse(apis.isEmpty(), "no retention across the peer's close is advertised");
        int api = apis.iterator().next();
        requireEvidence(api);
        RetentionTraffic traffic = requireRetentionTraffic();
        // A round records about eight events; the recorder retains a bounded number, and the trace must stay whole to be read.
        int rounds = Math.max(1, Math.min(retentionRaceRounds(), (observationRetention() - 16) / 10));
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.startOfSession(), Long.MAX_VALUE);
            List<HoldId> holds = new ArrayList<>();
            for (int i = 0; i < rounds; i++) {
                FaultRule rule = retaining(api, "race-" + api + "-" + i, BOUND);
                Retained held = new Retained(session, probe, traffic, api, rule, observationTimeout());
                AtomicReference<List<HoldOutcome>> outcome = new AtomicReference<>();
                AtomicReference<Throwable> failure = new AtomicReference<>();
                CountDownLatch go = new CountDownLatch(1);
                Thread release = RunWaits.fork("retention-release", () -> {
                    try {
                        RunWaits.await(go);
                        outcome.set(session.faults().release(rule.id()));
                    } catch (Throwable t) {
                        failure.set(t);
                    }
                });
                Thread close = RunWaits.fork("retention-close", () -> {
                    try {
                        RunWaits.await(go);
                        held.peer.close();
                    } catch (Throwable t) {
                        failure.set(t);
                    }
                });
                go.countDown();
                join(release);
                join(close);
                assertThat(failure.get()).as("round %d", i).isNull();
                assertThat(outcome.get()).as("round %d: one hold, released", i).singleElement().satisfies(o -> {
                    assertThat(o.state()).isEqualTo(HoldState.RELEASED);
                    assertThat(o.delivery()).isPresent();
                    holds.add(o.hold());
                });
            }
            assertThat(probe.awaitMatching(events -> releases(events).size() == rounds, observationTimeout()))
                    .as("every hold is resolved once; trace: %s", probe.events()).isTrue();
            // Close and drain before asserting absence or comparing events; no ignored wait or live-prefix absence.
            session.close();
            assertThat(probe.awaitEnd(observationTimeout())).isTrue();
            assertThat(probe.error()).isEmpty();
            List<ScenarioEvent> events = probe.events();
            Set<HoldId> resolved = new HashSet<>();
            for (ScenarioEvent.ResponseReleased r : releases(events)) {
                assertThat(resolved.add(r.holdId())).as("hold %s was resolved twice", r.holdId()).isTrue();
                boolean written = hasResponseFor(events, r.requestId());
                assertThat(written).as("%s: a ResponseWritten exists exactly for a delivery the backend claims", r.delivery())
                        .isEqualTo(r.delivery().orElseThrow().claimsWrite());
            }
            assertThat(resolved).containsExactlyInAnyOrderElementsOf(holds);
            ObservationAsserts.validCompleteTrace(events);
            assertIntact(probe);
        }
    }

    private static void join(Thread thread) {
        try {
            RunWaits.join(thread, Duration.ofSeconds(60).toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted joining a retention racer", e);
        }
        if (thread.isAlive()) {
            thread.interrupt();
            throw new IllegalStateException("a retention racer did not terminate: " + thread.getName());
        }
    }
}
