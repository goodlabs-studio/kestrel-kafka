// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.in.FaultHandle;
import studio.goodlabs.kafka.kestrel.application.port.in.FaultWait;
import studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.application.service.SessionFaultLifecycle;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.EventTrace;
import studio.goodlabs.kafka.kestrel.domain.event.HoldCause;
import studio.goodlabs.kafka.kestrel.domain.event.HoldOutcome;
import studio.goodlabs.kafka.kestrel.domain.event.HoldState;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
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
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * Proves the holds a backend advertises (#125, #58; ADR-0015 section 3a and acceptance scenarios 1 to 8):
 * {@code fault.before-apply.hold.api-N.signal} holds a request before it is applied and
 * {@code fault.before-send.withhold.api-N.signal} withholds the genuine response of a request that was applied,
 * each with its events ({@code observation.event.request-hold-resolved}, {@code response-withheld},
 * {@code response-released}). It drives Produce and OffsetCommit, with ordinary traffic from {@link HoldTraffic} and
 * the effect read through a state witness, never inferred from the events:
 *
 * <ul>
 *   <li>a held request has no effect while it is held, and the client is not answered; released (twice: the second
 *       release returns the established outcome), it is applied exactly once, the client is acknowledged, and the
 *       trace shows the rule matched, the hold established at {@code BEFORE_APPLY}, exactly one
 *       {@code RequestHoldResolved(RELEASED)} caused by it, and only then the response, to the connection the
 *       request arrived on;
 *   <li>when the client's connection is lost while the request is held, exactly one
 *       {@code RequestHoldResolved(DISCARDED, CONNECTION_LOST)} is recorded, the effect never appears, a later
 *       release returns the discard and processes nothing, and no response is recorded for the request;
 *   <li>closing the session discards an unresolved hold and records it before the stream ends;
 *   <li>a request held does not stop another request from being served;
 *   <li>a withheld response: the effect is applied while the client waits, the client sees nothing until the
 *       release, which is recorded before the response is written; when the connection is lost the response is
 *       dropped, recorded, and the effect stays (a loss never undoes it);
 *   <li>a rule that selects nothing never holds, a release of a rule that holds nothing is not-found (never a hang),
 *       and a hold the backend cannot prove (ApiVersions, Metadata, any API this contract does not drive) is refused
 *       naming exactly the ids it lacks.
 * </ul>
 *
 * <p>A backend advertises a hold only with the evidence that makes it attributable: the events that record it, the
 * connection of a request, and a witness of the effect ({@code HonestyCheck} and the first test fail without them).
 */
public interface HoldContract extends ObservationFixture {

    String GROUP = OffsetCommitFaultContract.GROUP;
    TopicPartition PARTITION = OffsetCommitFaultContract.PARTITION;

    Pattern REQUEST_HOLD = Pattern.compile("fault\\.before-apply\\.hold\\.api-(\\d+)\\.signal");
    Pattern RESPONSE_HOLD = Pattern.compile("fault\\.before-send\\.withhold\\.api-(\\d+)\\.signal");
    /** A hold released by itself after a bound (D2-09, D2-10), besides on signal. */
    Pattern REQUEST_HOLD_BOUND = Pattern.compile("fault\\.before-apply\\.hold\\.api-(\\d+)\\.bound");
    Pattern RESPONSE_HOLD_BOUND = Pattern.compile("fault\\.before-send\\.withhold\\.api-(\\d+)\\.bound");
    /** A request hold whose release answers the request with a typed error instead of processing it (ADR-0015 amendment of #56). */
    Pattern REQUEST_HOLD_ANSWER = Pattern.compile("fault\\.before-apply\\.hold\\.api-(\\d+)\\.answer-error");

    /** The release bound the timed tests use: long enough to measure, short enough to be cheap. */
    Duration BOUND = Duration.ofMillis(700);
    /** Two clocks (a backend's and this test's) are read: nothing is claimed to the millisecond. */
    Duration TOLERANCE = Duration.ofMillis(60);

    /** Whether {@code capability} is a hold cell or one of the hold events this contract proves. */
    static boolean isHoldId(CapabilityId capability) {
        String id = capability.value();
        return REQUEST_HOLD.matcher(id).matches()
                || RESPONSE_HOLD.matcher(id).matches()
                || REQUEST_HOLD_BOUND.matcher(id).matches()
                || RESPONSE_HOLD_BOUND.matcher(id).matches()
                || REQUEST_HOLD_ANSWER.matcher(id).matches()
                || capability.equals(ObservationCapabilities.REQUEST_HOLD_RESOLVED)
                || capability.equals(ObservationCapabilities.RESPONSE_WITHHELD)
                || capability.equals(ObservationCapabilities.RESPONSE_RELEASED);
    }

    default Optional<HoldTraffic> holdTraffic() {
        return Optional.empty();
    }

    private HoldTraffic requireHoldTraffic() {
        return holdTraffic().orElseThrow(() -> new AssertionError("the backend advertises a hold but its test class "
                + "supplies no HoldTraffic to prove it"));
    }

    private Set<HoldTraffic.Api> apisOf(Pattern cell) {
        Set<HoldTraffic.Api> apis = new TreeSet<>();
        for (CapabilityId id : createBackend().capabilities().supported()) {
            Matcher m = cell.matcher(id.value());
            if (!m.matches()) {
                continue;
            }
            int key = Integer.parseInt(m.group(1));
            if (ReadHoldContract.READ_APIS.contains(key)) {
                continue; // a read has no effect to witness: the read hold contract proves it with the client that waits
            }
            HoldTraffic.Api api = null;
            for (HoldTraffic.Api candidate : HoldTraffic.Api.values()) {
                if (candidate.key() == key) {
                    api = candidate;
                }
            }
            if (api == null) {
                throw new AssertionError(id + " is advertised for an API this contract cannot drive: a hold is "
                        + "proven only where its effect can be read with a witness (Produce and OffsetCommit)");
            }
            apis.add(api);
        }
        return apis;
    }

    private static RequestSelector selector(HoldTraffic.Api api) {
        if (api == HoldTraffic.Api.END_TXN) {
            return new RequestSelector(
                    KafkaApiKey.of(HoldTraffic.Api.END_TXN.key()), Optional.empty(), Optional.empty(), Optional.empty(),
                    new Occurrence(1, OccurrenceScope.CLUSTER));
        }
        return api == HoldTraffic.Api.PRODUCE
                ? RequestSelector.of(
                        KnownKafkaIds.PRODUCE, PARTITION.topic(), PARTITION.partition(),
                        new Occurrence(1, OccurrenceScope.TOPIC_PARTITION))
                : new RequestSelector(
                        KnownKafkaIds.OFFSET_COMMIT,
                        Optional.of(PARTITION.topic()),
                        Optional.of(PARTITION.partition()),
                        Optional.of(GROUP),
                        new Occurrence(1, OccurrenceScope.CLUSTER));
    }

    private static FaultRule requestHold(HoldTraffic.Api api, String id) {
        return new FaultRule(new RuleId(id), selector(api), RequestPhase.BEFORE_APPLY, new RuleAction.HoldRequest());
    }

    private static FaultRule timedRequestHold(HoldTraffic.Api api, String id, Duration bound) {
        return new FaultRule(new RuleId(id), selector(api), RequestPhase.BEFORE_APPLY, RuleAction.HoldRequest.after(bound));
    }

    private static FaultRule timedResponseHold(HoldTraffic.Api api, String id, Duration bound) {
        return new FaultRule(new RuleId(id), selector(api), RequestPhase.BEFORE_SEND, RuleAction.WithholdResponse.after(bound));
    }

    private static FaultRule responseHold(HoldTraffic.Api api, String id) {
        return new FaultRule(new RuleId(id), selector(api), RequestPhase.BEFORE_SEND, new RuleAction.WithholdResponse());
    }

    /** The evidence a hold is attributable by, and the witness of its effect: required before the claim is tested. */
    private void requireEvidence(HoldTraffic.Api api, boolean response) {
        requireObservation();
        requireArming();
        Set<CapabilityId> have = createBackend().capabilities().supported();
        List<CapabilityId> needed = new ArrayList<>(List.of(
                ObservationCapabilities.FAULT_APPLIED,
                ObservationCapabilities.REQUEST_OBSERVED,
                ObservationCapabilities.RULE_MATCHED,
                ObservationCapabilities.REQUEST_CONNECTION,
                response ? ObservationCapabilities.RESPONSE_WITHHELD : ObservationCapabilities.REQUEST_HOLD_RESOLVED,
                response ? ObservationCapabilities.RESPONSE_RELEASED : ObservationCapabilities.REQUEST_HOLD_RESOLVED,
                CoreCapabilities.STATE_INSPECTION,
                api == HoldTraffic.Api.PRODUCE || api == HoldTraffic.Api.END_TXN
                        ? StateQuery.capabilityOf("partition-offsets")
                        : StateQuery.capabilityOf("committed-offsets")));
        Set<CapabilityId> missing = new HashSet<>(needed);
        missing.removeAll(have);
        assertThat(missing)
                .as("a hold on %s is advertised only together with the evidence that makes it attributable: the events "
                        + "that record it, the connection of a request, and a witness of its effect", api)
                .isEmpty();
    }

    /** How many effects of {@code api} the cluster holds: records in the partition, or the committed offset (-1 for none). */
    private static long effect(ClusterSession session, HoldTraffic.Api api) {
        if (api == HoldTraffic.Api.END_TXN) {
            // The effect of an EndTxn that commits is that the last stable offset reaches the end of the log: until
            // then the open transaction's records are not visible to a read_committed reader (D3-12, D3-13).
            return partitionOffsets(session).lastStableOffset().orElseThrow(
                    () -> new AssertionError("a witness of the effect of EndTxn needs the last stable offset"));
        }
        if (api == HoldTraffic.Api.PRODUCE) {
            StateAnswer answer = session.state()
                    .snapshot(StateRequest.unordered(new StateQuery.PartitionOffsets(Set.of(PARTITION))))
                    .answer();
            assertThat(answer).isInstanceOf(StateAnswer.Present.class);
            StateValue.PartitionOffsetsValue value =
                    (StateValue.PartitionOffsetsValue) ((StateAnswer.Present) answer).value();
            return value.offsets().get(PARTITION).highWatermark();
        }
        StateAnswer answer = session.state()
                .snapshot(StateRequest.unordered(StateQuery.CommittedOffsets.allOf(GROUP)))
                .answer();
        assertThat(answer).isInstanceOf(StateAnswer.Present.class);
        Map<TopicPartition, Long> offsets =
                ((StateValue.CommittedOffsetsValue) ((StateAnswer.Present) answer).value()).offsets();
        return offsets.getOrDefault(PARTITION, -1L);
    }

    private static StateValue.PartitionOffset partitionOffsets(ClusterSession session) {
        StateAnswer answer = session.state()
                .snapshot(StateRequest.unordered(new StateQuery.PartitionOffsets(Set.of(PARTITION))))
                .answer();
        assertThat(answer).isInstanceOf(StateAnswer.Present.class);
        return ((StateValue.PartitionOffsetsValue) ((StateAnswer.Present) answer).value()).offsets().get(PARTITION);
    }

    private static long none(HoldTraffic.Api api) {
        return api == HoldTraffic.Api.OFFSET_COMMIT ? -1 : 0;
    }

    /** The effect of one request that took effect: a record, a committed offset, or a committed transaction of one record. */
    private static long applied(HoldTraffic.Api api) {
        switch (api) {
            case PRODUCE:
                return 1;
            case END_TXN:
                return 2; // the record and the commit marker: the log ends at 2 and the last stable offset reaches it
            default:
                return HoldTraffic.COMMIT_OFFSET;
        }
    }

    /**
     * Asserts that the request of a second, unheld client took effect while another request of the same API is held.
     * For EndTxn the held transaction is still open and pins the last stable offset at its own first record, so the
     * other's commit shows as the log ending after three entries (the held record, the other's record and its marker)
     * with the stable offset still at the held transaction's start.
     */
    private static void assertOtherApplied(ClusterSession session, HoldTraffic.Api api, String what) {
        if (api == HoldTraffic.Api.END_TXN) {
            StateValue.PartitionOffset offsets = partitionOffsets(session);
            assertThat(offsets.highWatermark()).as("%s: %s: the other transaction was committed", api, what).isEqualTo(3);
            assertThat(offsets.lastStableOffset())
                    .as("%s: %s: an open (held) transaction pins the last stable offset", api, what)
                    .hasValue(0);
            return;
        }
        assertThat(effect(session, api)).as("%s: %s", api, what).isEqualTo(applied(api));
    }

    private ObservationProbe watch(ClusterSession session) {
        return ObservationProbe.subscribe(session, ReplayPosition.startOfSession());
    }

    private <T extends ScenarioEvent> T await(ObservationProbe probe, Class<T> type, String what) {
        return probe.awaitFirst(type, observationTimeout()).orElseThrow(() -> new AssertionError(
                what + ": " + type.getSimpleName() + " was never recorded; trace: " + probe.events()));
    }

    private static boolean hasResponseFor(ObservationProbe probe, RequestId request) {
        return probe.events().stream()
                .anyMatch(e -> e instanceof ScenarioEvent.ResponseWritten w && w.requestId().equals(request));
    }

    private ScenarioEvent.RequestHoldResolved resolution(ObservationProbe probe) {
        return await(probe, ScenarioEvent.RequestHoldResolved.class, "the resolution of the hold");
    }

    /**
     * Exactly one resolution is a claim about the whole trace, so it is judged on the completed trace: the session is closed and
     * its observation stream awaited to its end, not sampled when the last client call returned. Nothing a hold recorded after the
     * resolution can be missing from it, and the closing adds no resolution of a hold that is already resolved.
     */
    private void drainTrace(ClusterSession session, ObservationProbe probe, Object api) {
        session.close();
        assertThat(probe.awaitEnd(observationTimeout())).as("%s: the observation ended with the session", api).isTrue();
        assertThat(probe.error()).as("%s: the observation trace completed without error", api).isEmpty();
        assertThat(probe.completed()).as("%s: successful drain", api).isTrue();
    }

    private void assertOneResolution(ClusterSession session, ObservationProbe probe, Object api, String why) {
        drainTrace(session, probe, api);
        assertThat(probe.events().stream().filter(e -> e instanceof ScenarioEvent.RequestHoldResolved))
                .as(why, api).hasSize(1);
    }

    private void assertIntact(ObservationProbe probe) {
        ObservationAsserts.assertOrderAndCausality(probe.events());
        ObservationAsserts.validTrace(probe.events()); // refuses a trace that contradicts the hold rules of ADR-0015 section 3a
    }

    // ------------------------------------------------------------------------------------------------------
    // request holds

    @Test
    default void aHeldRequestHasNoEffectUntilReleasedAndIsThenAppliedOnceAndAnsweredOnTheConnectionItArrivedOn() {
        Set<HoldTraffic.Api> apis = apisOf(REQUEST_HOLD);
        Assumptions.assumeFalse(apis.isEmpty(), "no request hold is advertised");
        for (HoldTraffic.Api api : apis) {
            requireEvidence(api, false);
            HoldTraffic traffic = requireHoldTraffic();
            FaultRule rule = requestHold(api, "hold-" + api);
            assertThat(FaultCapabilities.required(rule).stream().map(CapabilityId::value))
                    .contains("fault.before-apply.hold.api-" + api.key() + ".signal");
            try (ClusterSession session = createBackend().start(sampleSpec())) {
                ObservationProbe probe = watch(session);
                session.faults().arm(rule);
                assertThat(effect(session, api)).as("%s: nothing is applied to begin with", api).isEqualTo(none(api));

                HoldTraffic.PendingRequest pending = traffic.start(session, api);
                ScenarioEvent.FaultApplied held = await(probe, ScenarioEvent.FaultApplied.class, api + ": the hold");

                assertThat(held.ruleId()).isEqualTo(rule.id());
                assertThat(held.phase()).as("%s: a hold is established before the request is applied", api)
                        .isEqualTo(RequestPhase.BEFORE_APPLY);
                assertThat(pending.outcome()).as("%s: the client is not answered while its request is held", api).isEmpty();
                assertThat(effect(session, api)).as("%s: a held request has had no effect", api).isEqualTo(none(api));
                assertThat(probe.events())
                        .as("%s: nothing is resolved while the request is held", api)
                        .noneMatch(e -> e instanceof ScenarioEvent.RequestHoldResolved);

                List<HoldOutcome> first = session.faults().release(rule.id());
                List<HoldOutcome> second = session.faults().release(rule.id());

                assertThat(first).as("%s: one hold, released", api).singleElement().satisfies(o -> {
                    assertThat(o.state()).isEqualTo(HoldState.RELEASED);
                    assertThat(o.cause()).isEqualTo(HoldCause.RELEASE_REQUESTED);
                    assertThat(o.request()).isEqualTo(held.requestId());
                });
                assertThat(second).as("%s: a repeated release returns the established outcome", api).isEqualTo(first);
                assertThat(pending.awaitOutcome(observationTimeout()))
                        .as("%s: the client is answered once the request is released", api)
                        .isEqualTo(HoldTraffic.Outcome.ACKNOWLEDGED);
                assertThat(effect(session, api))
                        .as("%s: the released request is applied exactly once", api)
                        .isEqualTo(applied(api));

                ScenarioEvent.RequestHoldResolved resolved = resolution(probe);
                assertThat(resolved.state()).isEqualTo(HoldState.RELEASED);
                assertThat(resolved.cause()).isEqualTo(HoldCause.RELEASE_REQUESTED);
                assertThat(resolved.ruleId()).isEqualTo(rule.id());
                assertThat(resolved.requestId()).isEqualTo(held.requestId());
                assertThat(resolved.holdId()).isEqualTo(first.get(0).hold());
                assertThat(resolved.causedBy()).as("%s: the resolution is caused by the hold's FaultApplied", api)
                        .contains(held.eventId());
                ScenarioEvent.RequestObserved request = probe.events().stream()
                        .filter(e -> e instanceof ScenarioEvent.RequestObserved r && r.requestId().equals(held.requestId()))
                        .map(e -> (ScenarioEvent.RequestObserved) e)
                        .findFirst()
                        .orElseThrow(() -> new AssertionError(api + ": the held request was never observed"));
                assertThat(request.connection())
                        .as("%s: the resolution names the connection the request is bound to", api)
                        .contains(resolved.connection());
                if (createBackend().capabilities().supports(ObservationCapabilities.RESPONSE_WRITTEN)) {
                    assertThat(probe.awaitMatching(events -> hasResponseFor(probe, held.requestId()), observationTimeout()))
                            .as("%s: the response of the released request is recorded", api).isTrue();
                    ScenarioEvent.ResponseWritten written = probe.events().stream()
                            .filter(e -> e instanceof ScenarioEvent.ResponseWritten w && w.requestId().equals(held.requestId()))
                            .map(e -> (ScenarioEvent.ResponseWritten) e)
                            .findFirst()
                            .orElseThrow();
                    assertThat(written.sequence()).as("%s: a released request is answered after its resolution", api)
                            .isGreaterThan(resolved.sequence());
                    if (createBackend().capabilities().supports(ObservationCapabilities.RESPONSE_CONNECTION)) {
                        assertThat(written.connection()).as("%s: the response is attributed to the held request's connection", api)
                                .contains(resolved.connection());
                    }
                }
                assertThat(held.sequence()).isLessThan(resolved.sequence());
                assertOneResolution(session, probe, api, "%s: exactly one resolution");
                assertIntact(probe);
            }
        }
    }

    /**
     * The hold that answers (cell {@code fault.before-apply.hold.api-N.answer-error}): released, the request is not processed but answered
     * with the rule's error, decided from the request alone. The client is told the error, the request was never applied (read through the
     * witness, while another client's request of the same API <em>is</em> applied meanwhile, so what changed while it was held does not
     * reach the answer), exactly one resolution (released) is recorded, and the response recorded for it is attributed to the hold.
     */
    @Test
    default void aHeldRequestThatIsToBeAnsweredWithAnErrorIsNeverProcessedAndTheClientIsToldTheErrorOnRelease() {
        Set<HoldTraffic.Api> apis = apisOf(REQUEST_HOLD_ANSWER);
        Assumptions.assumeFalse(apis.isEmpty(), "no hold that answers with an error is advertised");
        for (HoldTraffic.Api api : apis) {
            requireEvidence(api, false);
            HoldTraffic traffic = requireHoldTraffic();
            // A code a client does not retry, so what it is told is the error: MESSAGE_TOO_LARGE for a Produce, OFFSET_METADATA_TOO_LARGE for a commit.
            int code = api == HoldTraffic.Api.PRODUCE ? 10 : 12;
            FaultRule rule = new FaultRule(new RuleId("hold-answer-" + api), selector(api), RequestPhase.BEFORE_APPLY,
                    RuleAction.HoldRequest.answeringWith(KafkaErrorCode.of(code)));
            assertThat(FaultCapabilities.required(rule).stream().map(CapabilityId::value))
                    .contains("fault.before-apply.hold.api-" + api.key() + ".signal",
                            "fault.before-apply.hold.api-" + api.key() + ".answer-error",
                            "fault.before-apply.error.api-" + api.key() + ".code-" + code);
            try (ClusterSession session = createBackend().start(sampleSpec())) {
                ObservationProbe probe = watch(session);
                session.faults().arm(rule);

                HoldTraffic.PendingRequest pending = traffic.start(session, api);
                ScenarioEvent.FaultApplied held = await(probe, ScenarioEvent.FaultApplied.class, api + ": the hold");
                assertThat(held.phase()).isEqualTo(RequestPhase.BEFORE_APPLY);
                assertThat(pending.outcome()).as("%s: the client is not answered while its request is held", api).isEmpty();
                if (api == HoldTraffic.Api.PRODUCE) {
                    HoldTraffic.PendingRequest other = traffic.start(session, api);
                    assertThat(other.awaitOutcome(observationTimeout())).as("%s: another client's request is served meanwhile", api)
                            .isEqualTo(HoldTraffic.Outcome.ACKNOWLEDGED);
                    assertThat(effect(session, api)).as("%s: and applied", api).isEqualTo(applied(api));
                }

                List<HoldOutcome> released = session.faults().release(rule.id());

                assertThat(released).as("%s: one hold, released", api).singleElement()
                        .satisfies(o -> assertThat(o.state()).isEqualTo(HoldState.RELEASED));
                assertThat(pending.awaitOutcome(observationTimeout()))
                        .as("%s: the client is told the error when the request is released", api).isEqualTo(HoldTraffic.Outcome.FAILED);
                assertThat(effect(session, api))
                        .as("%s: the held request was never applied", api)
                        .isEqualTo(api == HoldTraffic.Api.PRODUCE ? applied(api) : none(api));
                ScenarioEvent.RequestHoldResolved resolved = resolution(probe);
                assertThat(resolved.state()).isEqualTo(HoldState.RELEASED);
                assertThat(resolved.requestId()).isEqualTo(held.requestId());
                if (createBackend().capabilities().supports(ObservationCapabilities.RESPONSE_WRITTEN)) {
                    assertThat(probe.awaitMatching(events -> hasResponseFor(probe, held.requestId()), observationTimeout()))
                            .as("%s: the answer is recorded", api).isTrue();
                    ScenarioEvent.ResponseWritten written = probe.events().stream()
                            .filter(e -> e instanceof ScenarioEvent.ResponseWritten w && w.requestId().equals(held.requestId()))
                            .map(e -> (ScenarioEvent.ResponseWritten) e)
                            .findFirst()
                            .orElseThrow();
                    assertThat(written.sequence()).as("%s: written after the resolution", api).isGreaterThan(resolved.sequence());
                    assertThat(written.causedBy()).as("%s: the answer is attributed to the hold", api).contains(held.eventId());
                    if (createBackend().capabilities().supports(ObservationCapabilities.RESPONSE_ERRORS)) {
                        assertThat(written.errors().map(e -> e.entities().stream().map(x -> (int) x.error().value()).toList()).orElse(List.<Integer>of()))
                                .as("%s: the recorded response reports the error", api).contains(Integer.valueOf(code));
                    }
                }
                assertOneResolution(session, probe, api, "%s: exactly one resolution");
                assertIntact(probe);
            }
        }
    }

    @Test
    default void theLossOfTheConnectionOfAHeldRequestDiscardsItAndItIsNeverProcessed() {
        Set<HoldTraffic.Api> apis = apisOf(REQUEST_HOLD);
        Assumptions.assumeFalse(apis.isEmpty(), "no request hold is advertised");
        for (HoldTraffic.Api api : apis) {
            requireEvidence(api, false);
            HoldTraffic traffic = requireHoldTraffic();
            FaultRule rule = requestHold(api, "hold-lost-" + api);
            try (ClusterSession session = createBackend().start(sampleSpec())) {
                ObservationProbe probe = watch(session);
                session.faults().arm(rule);
                HoldTraffic.PendingRequest pending = traffic.start(session, api);
                ScenarioEvent.FaultApplied held = await(probe, ScenarioEvent.FaultApplied.class, api + ": the hold");

                pending.loseConnection();

                ScenarioEvent.RequestHoldResolved resolved = resolution(probe);
                assertThat(resolved.state()).as("%s: the loss of its connection discards the request", api)
                        .isEqualTo(HoldState.DISCARDED);
                assertThat(resolved.cause()).isEqualTo(HoldCause.CONNECTION_LOST);
                assertThat(resolved.requestId()).isEqualTo(held.requestId());
                assertThat(resolved.causedBy()).contains(held.eventId());
                assertThat(effect(session, api)).as("%s: a discarded request is never processed", api).isEqualTo(none(api));

                List<HoldOutcome> late = session.faults().release(rule.id());
                assertThat(late).as("%s: a release after the discard returns the discard", api).singleElement()
                        .satisfies(o -> {
                            assertThat(o.state()).isEqualTo(HoldState.DISCARDED);
                            assertThat(o.cause()).isEqualTo(HoldCause.CONNECTION_LOST);
                        });
                assertThat(effect(session, api)).as("%s: and it processed nothing", api).isEqualTo(none(api));
                assertThat(hasResponseFor(probe, held.requestId()))
                        .as("%s: a discarded request has no response", api).isFalse();
                assertThat(ObservationAsserts.validTrace(probe.events()).request(held.requestId()).orElseThrow().neverAnswered())
                        .as("%s: the discard is the positive evidence that it was never answered, even in a live prefix", api)
                        .contains(true);
                assertOneResolution(session, probe, api, "%s: exactly one resolution, whatever came after");
                assertIntact(probe);
            }
        }
    }

    @Test
    default void closingTheSessionDiscardsAnUnresolvedHoldAndRecordsItBeforeTheStreamEnds() {
        Set<HoldTraffic.Api> apis = apisOf(REQUEST_HOLD);
        Assumptions.assumeFalse(apis.isEmpty(), "no request hold is advertised");
        for (HoldTraffic.Api api : apis) {
            requireEvidence(api, false);
            HoldTraffic traffic = requireHoldTraffic();
            FaultRule rule = requestHold(api, "hold-close-" + api);
            ClusterSession session = createBackend().start(sampleSpec());
            ObservationProbe probe = watch(session);
            session.faults().arm(rule);
            HoldTraffic.PendingRequest pending = traffic.start(session, api);
            ScenarioEvent.FaultApplied held = await(probe, ScenarioEvent.FaultApplied.class, api + ": the hold");

            session.close();

            assertThat(probe.awaitEnd(observationTimeout())).as("%s: the stream ends once the session is closed", api).isTrue();
            assertThat(probe.error()).as("%s: it ends normally, so the trace is complete", api).isEmpty();
            ScenarioEvent.RequestHoldResolved resolved = resolution(probe);
            assertThat(resolved.state()).as("%s: closing discards what nobody released", api).isEqualTo(HoldState.DISCARDED);
            assertThat(resolved.cause()).isEqualTo(HoldCause.SESSION_CLOSED);
            assertThat(resolved.causedBy()).contains(held.eventId());
            assertThat(probe.events().stream().filter(e -> e instanceof ScenarioEvent.RequestHoldResolved))
                    .as("%s: exactly one resolution", api).hasSize(1);
            assertThat(hasResponseFor(probe, held.requestId())).isFalse();
            ObservationAsserts.validCompleteTrace(probe.events());
            ObservationAsserts.assertOrderAndCausality(probe.events());
            pending.loseConnection(); // the client's side is released, whatever it is
        }
    }

    @Test
    default void aRequestIsServedWhileAnotherIsHeld() {
        Set<HoldTraffic.Api> apis = apisOf(REQUEST_HOLD);
        Assumptions.assumeFalse(apis.isEmpty(), "no request hold is advertised");
        for (HoldTraffic.Api api : apis) {
            requireEvidence(api, false);
            HoldTraffic traffic = requireHoldTraffic();
            FaultRule rule = requestHold(api, "hold-overtaken-" + api);
            try (ClusterSession session = createBackend().start(sampleSpec())) {
                ObservationProbe probe = watch(session);
                session.faults().arm(rule);
                HoldTraffic.PendingRequest held = traffic.start(session, api);
                await(probe, ScenarioEvent.FaultApplied.class, api + ": the hold");

                HoldTraffic.PendingRequest other = traffic.start(session, api);

                assertThat(other.awaitOutcome(observationTimeout()))
                        .as("%s: a held request does not stop another request, on a connection of its own, from being served", api)
                        .isEqualTo(HoldTraffic.Outcome.ACKNOWLEDGED);
                assertThat(held.outcome()).as("%s: while the held one still waits", api).isEmpty();
                assertOtherApplied(session, api, "only the request that was not held has taken effect");
                session.faults().release(rule.id());
                assertThat(held.awaitOutcome(observationTimeout())).isEqualTo(HoldTraffic.Outcome.ACKNOWLEDGED);
            }
        }
    }

    @Test
    default void aReleaseThroughANewArmingNeverReleasesAnEarlierArmingsHold() {
        Set<HoldTraffic.Api> apis = apisOf(REQUEST_HOLD);
        Assumptions.assumeFalse(apis.isEmpty(), "no request hold is advertised");
        HoldTraffic.Api api = apis.iterator().next();
        requireEvidence(api, false);
        HoldTraffic traffic = requireHoldTraffic();
        FaultRule rule = requestHold(api, "hold-rearmed");
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = watch(session);
            session.faults().arm(rule);
            HoldTraffic.PendingRequest earlier = traffic.start(session, api);
            ScenarioEvent.FaultApplied first = await(probe, ScenarioEvent.FaultApplied.class, api + ": the first hold");

            // The rule is disarmed and armed again under the same id: a new arming, with a hold of its own.
            session.faults().disarm(rule.id());
            session.faults().arm(rule);
            HoldTraffic.PendingRequest later = traffic.start(session, api);
            assertThat(probe.awaitMatching(
                            events -> events.stream().filter(e -> e instanceof ScenarioEvent.FaultApplied).count() == 2,
                            observationTimeout()))
                    .as("%s: the new arming holds its own request", api)
                    .isTrue();

            List<HoldOutcome> outcomes = session.faults().release(rule.id());

            assertThat(outcomes)
                    .as("%s: a release resolves only what the arming it goes through holds", api)
                    .singleElement()
                    .satisfies(o -> {
                        assertThat(o.state()).isEqualTo(HoldState.RELEASED);
                        assertThat(o.request()).isNotEqualTo(first.requestId());
                    });
            assertThat(later.awaitOutcome(observationTimeout())).isEqualTo(HoldTraffic.Outcome.ACKNOWLEDGED);
            assertThat(earlier.outcome())
                    .as("%s: the earlier arming's request is still held, not answered", api)
                    .isEmpty();
            assertOtherApplied(session, api, "only the new arming's request was applied: the earlier one is still not applied");
            assertThat(probe.events().stream()
                            .filter(e -> e instanceof ScenarioEvent.RequestHoldResolved r && r.requestId().equals(first.requestId())))
                    .as("%s: the earlier hold has no resolution yet", api)
                    .isEmpty();
        }
    }

    @Test
    default void theHoldIsReleasedAndWaitedForThroughTheTypedHandle() {
        Set<HoldTraffic.Api> apis = apisOf(REQUEST_HOLD);
        Assumptions.assumeFalse(apis.isEmpty(), "no request hold is advertised");
        HoldTraffic.Api api = apis.iterator().next();
        requireEvidence(api, false);
        HoldTraffic traffic = requireHoldTraffic();
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            SessionFaultLifecycle lifecycle = new SessionFaultLifecycle(session);
            FaultHandle handle = lifecycle.arm(requestHold(api, "hold-handle"));
            assertThatThrownBy(handle::release)
                    .as("a rule that holds nothing yet is not found, never a hang")
                    .isInstanceOf(BackendError.NotFound.class);
            HoldTraffic.PendingRequest pending = traffic.start(session, api);
            assertThat(handle.waitFired(observationTimeout())).isInstanceOf(FaultWait.Fired.class);
            assertThat(handle.waitResolved(Duration.ofMillis(200))).as("held, so not resolved").isInstanceOf(FaultWait.TimedOut.class);

            assertThat(handle.release()).singleElement().satisfies(o -> assertThat(o.state()).isEqualTo(HoldState.RELEASED));

            assertThat(handle.waitResolved(observationTimeout())).isInstanceOf(FaultWait.Fired.class);
            assertThat(pending.awaitOutcome(observationTimeout())).isEqualTo(HoldTraffic.Outcome.ACKNOWLEDGED);
            lifecycle.disarmAll();
        }
    }

    @Test
    default void aHoldRuleThatSelectsNothingNeverHoldsAndHasNothingToRelease() {
        Set<HoldTraffic.Api> apis = apisOf(REQUEST_HOLD);
        Assumptions.assumeFalse(apis.isEmpty(), "no request hold is advertised");
        HoldTraffic.Api api = apis.iterator().next();
        requireEvidence(api, false);
        HoldTraffic traffic = requireHoldTraffic();
        RequestSelector s = selector(api);
        FaultRule never = new FaultRule(
                new RuleId("never"),
                new RequestSelector(s.api(), s.topic(), s.partition(), s.group(), new Occurrence(5, s.occurrence().scope())),
                RequestPhase.BEFORE_APPLY,
                new RuleAction.HoldRequest());
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = watch(session);
            session.faults().arm(never);

            assertThat(traffic.start(session, api).awaitOutcome(observationTimeout()))
                    .as("a request the rule does not select is answered at once")
                    .isEqualTo(HoldTraffic.Outcome.ACKNOWLEDGED);

            assertThat(probe.events())
                    .noneMatch(e -> e instanceof ScenarioEvent.FaultApplied || e instanceof ScenarioEvent.RequestHoldResolved);
            assertThatThrownBy(() -> session.faults().release(never.id())).isInstanceOf(BackendError.NotFound.class);
            assertThatThrownBy(() -> session.faults().release(new RuleId("no-such-rule"))).isInstanceOf(BackendError.NotFound.class);
        }
    }

    // ------------------------------------------------------------------------------------------------------
    // response holds

    @Test
    default void aWithheldResponseIsNotSeenUntilReleasedAndItsEffectIsAlreadyApplied() {
        Set<HoldTraffic.Api> apis = apisOf(RESPONSE_HOLD);
        Assumptions.assumeFalse(apis.isEmpty(), "no response hold is advertised");
        for (HoldTraffic.Api api : apis) {
            requireEvidence(api, true);
            HoldTraffic traffic = requireHoldTraffic();
            FaultRule rule = responseHold(api, "withhold-" + api);
            try (ClusterSession session = createBackend().start(sampleSpec())) {
                ObservationProbe probe = watch(session);
                session.faults().arm(rule);

                HoldTraffic.PendingRequest pending = traffic.start(session, api);
                ScenarioEvent.ResponseWithheld withheld = await(probe, ScenarioEvent.ResponseWithheld.class, api + ": the withholding");

                assertThat(withheld.ruleId()).isEqualTo(rule.id());
                assertThat(pending.outcome()).as("%s: the client sees nothing of a withheld response", api).isEmpty();
                assertThat(effect(session, api))
                        .as("%s: the request was processed: the effect of a withheld response is already applied", api)
                        .isEqualTo(applied(api));

                List<HoldOutcome> first = session.faults().release(rule.id());
                List<HoldOutcome> second = session.faults().release(rule.id());

                assertThat(first).singleElement().satisfies(o -> {
                    assertThat(o.state()).isEqualTo(HoldState.RELEASED);
                    assertThat(o.cause()).isEqualTo(HoldCause.RELEASE_REQUESTED);
                    assertThat(o.hold()).isEqualTo(withheld.holdId());
                });
                assertThat(second).as("%s: a repeated release returns the established outcome", api).isEqualTo(first);
                assertThat(pending.awaitOutcome(observationTimeout()))
                        .as("%s: the client gets its response once it is released", api)
                        .isEqualTo(HoldTraffic.Outcome.ACKNOWLEDGED);
                assertThat(effect(session, api)).as("%s: the effect was applied once, not again", api).isEqualTo(applied(api));

                ScenarioEvent.FaultApplied fault = await(probe, ScenarioEvent.FaultApplied.class, api + ": the fault");
                ScenarioEvent.ResponseReleased released = await(probe, ScenarioEvent.ResponseReleased.class, api + ": the release");
                assertThat(fault.phase()).isEqualTo(RequestPhase.BEFORE_SEND);
                assertThat(withheld.causedBy()).as("%s: the withholding is caused by the fault", api).contains(fault.eventId());
                assertThat(released.causedBy()).as("%s: the release is caused by the withholding", api).contains(withheld.eventId());
                assertThat(released.state()).isEqualTo(HoldState.RELEASED);
                assertThat(released.cause()).isEqualTo(HoldCause.RELEASE_REQUESTED);
                assertThat(released.holdId()).isEqualTo(withheld.holdId());
                if (createBackend().capabilities().supports(ObservationCapabilities.RESPONSE_WRITTEN)) {
                    assertThat(probe.awaitMatching(events -> hasResponseFor(probe, withheld.requestId()), observationTimeout()))
                            .isTrue();
                    ScenarioEvent.ResponseWritten written = probe.events().stream()
                            .filter(e -> e instanceof ScenarioEvent.ResponseWritten w && w.requestId().equals(withheld.requestId()))
                            .map(e -> (ScenarioEvent.ResponseWritten) e)
                            .findFirst()
                            .orElseThrow();
                    assertThat(written.sequence()).as("%s: the response is written after its release is recorded", api)
                            .isGreaterThan(released.sequence());
                }
                assertThat(probe.events().stream().filter(e -> e instanceof ScenarioEvent.ResponseReleased))
                        .as("%s: exactly one release", api).hasSize(1);
                assertIntact(probe);
            }
        }
    }

    @Test
    default void theLossOfTheConnectionOfAWithheldResponseDropsItAndNeverUndoesTheEffect() {
        Set<HoldTraffic.Api> apis = apisOf(RESPONSE_HOLD);
        Assumptions.assumeFalse(apis.isEmpty(), "no response hold is advertised");
        for (HoldTraffic.Api api : apis) {
            requireEvidence(api, true);
            HoldTraffic traffic = requireHoldTraffic();
            FaultRule rule = responseHold(api, "withhold-lost-" + api);
            try (ClusterSession session = createBackend().start(sampleSpec())) {
                ObservationProbe probe = watch(session);
                session.faults().arm(rule);
                HoldTraffic.PendingRequest pending = traffic.start(session, api);
                ScenarioEvent.ResponseWithheld withheld = probe.awaitFirst(ScenarioEvent.ResponseWithheld.class, e -> e.ruleId().equals(rule.id()), observationTimeout())
                        .orElseThrow(() -> new AssertionError(api + ": no matching withholding; trace: " + probe.events()));

                assertThat(effect(session, api)).as("%s: the effect is applied before connection loss", api).isEqualTo(applied(api));
                pending.loseConnection();

                ScenarioEvent.ResponseReleased dropped = probe.awaitFirst(ScenarioEvent.ResponseReleased.class,
                        e -> e.holdId().equals(withheld.holdId()) && e.requestId().equals(withheld.requestId()), observationTimeout())
                        .orElseThrow(() -> new AssertionError(api + ": no matching drop; trace: " + probe.events()));
                assertThat(dropped.state()).as("%s: the loss drops the response", api).isEqualTo(HoldState.DISCARDED);
                assertThat(dropped.cause()).isEqualTo(HoldCause.CONNECTION_LOST);
                assertThat(dropped.holdId()).isEqualTo(withheld.holdId());
                assertThat(effect(session, api)).as("%s: a loss never undoes the effect", api).isEqualTo(applied(api));
                assertThat(session.faults().release(rule.id()))
                        .as("%s: a release after the drop returns the drop", api)
                        .singleElement()
                        .satisfies(o -> {
                            assertThat(o.state()).isEqualTo(HoldState.DISCARDED);
                            assertThat(o.cause()).isEqualTo(HoldCause.CONNECTION_LOST);
                            assertThat(o.hold()).isEqualTo(withheld.holdId());
                            assertThat(o.request()).isEqualTo(withheld.requestId());
                        });
                drainTrace(session, probe, api);
                assertThat(probe.events().stream().filter(e -> e instanceof ScenarioEvent.ResponseReleased r
                        && r.holdId().equals(withheld.holdId())))
                        .as("%s: exactly one response hold resolution", api).hasSize(1);
                assertThat(hasResponseFor(probe, withheld.requestId())).as("%s: a dropped response is never written", api).isFalse();
                assertThat(ObservationAsserts.validTrace(probe.events()).request(withheld.requestId()).orElseThrow().neverAnswered())
                        .as("%s: the drop is positive evidence of no answer", api).contains(true);
                assertIntact(probe);
            }
        }
    }

    // ------------------------------------------------------------------------------------------------------
    // timed release (D2-09, D2-10): a clock, so bounds are asserted, never an exact interleaving

    @Test
    default void aTimedRequestHoldReleasesItselfAfterItsBoundAndIsAppliedOnce() {
        Set<HoldTraffic.Api> apis = apisOf(REQUEST_HOLD_BOUND);
        Assumptions.assumeFalse(apis.isEmpty(), "no timed request hold is advertised");
        for (HoldTraffic.Api api : apis) {
            requireEvidence(api, false);
            HoldTraffic traffic = requireHoldTraffic();
            FaultRule rule = timedRequestHold(api, "timed-hold-" + api, BOUND);
            assertThat(FaultCapabilities.required(rule).stream().map(CapabilityId::value))
                    .contains("fault.before-apply.hold.api-" + api.key() + ".bound");
            try (ClusterSession session = createBackend().start(sampleSpec())) {
                ObservationProbe probe = watch(session);
                session.faults().arm(rule);
                long started = traffic.nanoTime();
                HoldTraffic.PendingRequest pending = traffic.start(session, api);
                ScenarioEvent.FaultApplied held = await(probe, ScenarioEvent.FaultApplied.class, api + ": the hold");
                assertThat(held.phase()).isEqualTo(RequestPhase.BEFORE_APPLY);
                assertThat(effect(session, api)).as("%s: a held request has no effect before its bound", api).isEqualTo(none(api));

                assertThat(pending.awaitOutcome(observationTimeout()))
                        .as("%s: nobody released it, the bound did", api).isEqualTo(HoldTraffic.Outcome.ACKNOWLEDGED);
                Duration elapsed = Duration.ofNanos(traffic.nanoTime() - started);
                assertThat(elapsed).as("%s: the client is answered no sooner than the bound", api)
                        .isGreaterThanOrEqualTo(BOUND.minus(TOLERANCE));
                assertThat(effect(session, api)).as("%s: applied exactly once after the bound", api).isEqualTo(applied(api));

                ScenarioEvent.RequestHoldResolved resolved = resolution(probe);
                assertThat(resolved.state()).isEqualTo(HoldState.RELEASED);
                assertThat(resolved.cause()).as("%s: the bound expired, nobody asked", api).isEqualTo(HoldCause.BOUND_EXPIRED);
                assertThat(resolved.causedBy()).contains(held.eventId());
                assertThat(Duration.between(held.timestamp(), resolved.timestamp()))
                        .as("%s: the resolution is recorded no sooner than the bound after the hold", api)
                        .isGreaterThanOrEqualTo(BOUND.minus(TOLERANCE));
                assertThat(session.faults().release(rule.id()))
                        .as("%s: a release after the expiry returns the established outcome", api)
                        .singleElement().satisfies(o -> {
                            assertThat(o.state()).isEqualTo(HoldState.RELEASED);
                            assertThat(o.cause()).isEqualTo(HoldCause.BOUND_EXPIRED);
                        });
                assertOneResolution(session, probe, api, "%s: exactly one resolution");
                assertIntact(probe);
            }
        }
    }

    @Test
    default void anExplicitReleaseBeforeTheBoundWinsAndTheBoundThenRecordsNothing() {
        Set<HoldTraffic.Api> apis = apisOf(REQUEST_HOLD_BOUND);
        Assumptions.assumeFalse(apis.isEmpty(), "no timed request hold is advertised");
        for (HoldTraffic.Api api : apis) {
            requireEvidence(api, false);
            HoldTraffic traffic = requireHoldTraffic();
            FaultRule rule = timedRequestHold(api, "timed-early-" + api, BOUND);
            try (ClusterSession session = createBackend().start(sampleSpec())) {
                ObservationProbe probe = watch(session);
                session.faults().arm(rule);
                HoldTraffic.PendingRequest pending = traffic.start(session, api);
                await(probe, ScenarioEvent.FaultApplied.class, api + ": the hold");

                List<HoldOutcome> released = session.faults().release(rule.id());
                assertThat(released).singleElement().satisfies(o -> {
                    assertThat(o.state()).isEqualTo(HoldState.RELEASED);
                    assertThat(o.cause()).as("%s: the release came first", api).isEqualTo(HoldCause.RELEASE_REQUESTED);
                });
                assertThat(pending.awaitOutcome(observationTimeout())).isEqualTo(HoldTraffic.Outcome.ACKNOWLEDGED);
                traffic.elapse(BOUND.plus(Duration.ofMillis(300))); // the one wait on a clock: the bound must pass and change nothing
                assertThat(resolution(probe).cause()).isEqualTo(HoldCause.RELEASE_REQUESTED);
                assertThat(effect(session, api)).as("%s: applied once", api).isEqualTo(applied(api));
                assertOneResolution(session, probe, api, "%s: the bound passing after a release records nothing more");
                assertIntact(probe);
            }
        }
    }

    @Test
    default void theLossOfTheConnectionBeforeTheBoundDiscardsATimedHoldAndTheBoundReleasesNothing() {
        Set<HoldTraffic.Api> apis = apisOf(REQUEST_HOLD_BOUND);
        Assumptions.assumeFalse(apis.isEmpty(), "no timed request hold is advertised");
        for (HoldTraffic.Api api : apis) {
            requireEvidence(api, false);
            HoldTraffic traffic = requireHoldTraffic();
            FaultRule rule = timedRequestHold(api, "timed-lost-" + api, BOUND);
            try (ClusterSession session = createBackend().start(sampleSpec())) {
                ObservationProbe probe = watch(session);
                session.faults().arm(rule);
                HoldTraffic.PendingRequest pending = traffic.start(session, api);
                await(probe, ScenarioEvent.FaultApplied.class, api + ": the hold");

                pending.loseConnection();

                ScenarioEvent.RequestHoldResolved resolved = resolution(probe);
                assertThat(resolved.state()).isEqualTo(HoldState.DISCARDED);
                assertThat(resolved.cause()).as("%s: the loss came first", api).isEqualTo(HoldCause.CONNECTION_LOST);
                traffic.elapse(BOUND.plus(Duration.ofMillis(300)));
                assertThat(effect(session, api)).as("%s: a discarded request is never processed", api).isEqualTo(none(api));
                assertOneResolution(session, probe, api, "%s: the bound passing after a discard records nothing more");
                assertIntact(probe);
            }
        }
    }

    @Test
    default void aTimedWithholdDelaysTheGenuineResponseByAtLeastItsBound() {
        Set<HoldTraffic.Api> apis = apisOf(RESPONSE_HOLD_BOUND);
        Assumptions.assumeFalse(apis.isEmpty(), "no timed response hold is advertised");
        for (HoldTraffic.Api api : apis) {
            requireEvidence(api, true);
            HoldTraffic traffic = requireHoldTraffic();
            FaultRule rule = timedResponseHold(api, "timed-withhold-" + api, BOUND);
            assertThat(FaultCapabilities.required(rule).stream().map(CapabilityId::value))
                    .contains("fault.before-send.withhold.api-" + api.key() + ".bound");
            try (ClusterSession session = createBackend().start(sampleSpec())) {
                ObservationProbe probe = watch(session);
                session.faults().arm(rule);
                long started = traffic.nanoTime();
                HoldTraffic.PendingRequest pending = traffic.start(session, api);
                ScenarioEvent.ResponseWithheld withheld = await(probe, ScenarioEvent.ResponseWithheld.class, api + ": the withholding");
                assertThat(effect(session, api)).as("%s: the effect is applied while the response is delayed", api)
                        .isEqualTo(applied(api));

                assertThat(pending.awaitOutcome(observationTimeout()))
                        .as("%s: the genuine response is delivered once the bound passes", api)
                        .isEqualTo(HoldTraffic.Outcome.ACKNOWLEDGED);
                Duration elapsed = Duration.ofNanos(traffic.nanoTime() - started);
                assertThat(elapsed).as("%s: the latency is at least the bound", api).isGreaterThanOrEqualTo(BOUND.minus(TOLERANCE));
                assertThat(effect(session, api)).as("%s: the effect was applied once", api).isEqualTo(applied(api));

                ScenarioEvent.ResponseReleased released = await(probe, ScenarioEvent.ResponseReleased.class, api + ": the release");
                assertThat(released.state()).isEqualTo(HoldState.RELEASED);
                assertThat(released.cause()).isEqualTo(HoldCause.BOUND_EXPIRED);
                assertThat(released.causedBy()).contains(withheld.eventId());
                assertThat(Duration.between(withheld.timestamp(), released.timestamp()))
                        .as("%s: released no sooner than the bound after the withholding", api)
                        .isGreaterThanOrEqualTo(BOUND.minus(TOLERANCE));
                assertThat(probe.events().stream().filter(e -> e instanceof ScenarioEvent.ResponseReleased))
                        .as("%s: exactly one release", api).hasSize(1);
                assertIntact(probe);
            }
        }
    }

    // ------------------------------------------------------------------------------------------------------
    // what is not proven is refused

    @Test
    default void aHoldTheBackendCannotProveIsRefusedNamingExactlyTheMissingIds() {
        requireArming();
        Set<CapabilityId> have = createBackend().capabilities().supported();
        List<FaultRule> cells = new ArrayList<>();
        for (int api : new int[] {37, 60}) { // CreatePartitions, DescribeCluster
            RequestSelector any = new RequestSelector(
                    new KafkaApiKey((short) api), Optional.empty(), Optional.empty(), new Occurrence(1, OccurrenceScope.CLUSTER));
            cells.add(new FaultRule(new RuleId("hold-api-" + api), any, RequestPhase.BEFORE_APPLY, new RuleAction.HoldRequest()));
            cells.add(new FaultRule(new RuleId("withhold-api-" + api), any, RequestPhase.BEFORE_SEND, new RuleAction.WithholdResponse()));
        }
        cells.sort(Comparator.comparing(r -> r.id().value()));
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            for (FaultRule rule : cells) {
                Set<CapabilityId> missing = new HashSet<>(FaultCapabilities.required(rule));
                missing.removeAll(have);
                if (missing.isEmpty()) {
                    throw new AssertionError(rule.id() + " is advertised for an API this contract cannot prove (no hold on "
                            + "an API outside the proven set is offered)");
                }
                assertThatThrownBy(() -> session.faults().arm(rule))
                        .as("%s is refused, never armed and ignored", rule.id())
                        .isInstanceOfSatisfying(BackendError.CapabilityMissing.class, e ->
                                assertThat(e.missing()).as("it names exactly what the backend lacks").isEqualTo(missing));
            }
        }
    }
}
