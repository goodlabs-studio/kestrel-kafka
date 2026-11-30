// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.EventTrace;
import studio.goodlabs.kafka.kestrel.domain.event.HoldCause;
import studio.goodlabs.kafka.kestrel.domain.event.HoldOutcome;
import studio.goodlabs.kafka.kestrel.domain.event.HoldState;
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

/**
 * Proves the holds a backend advertises on the read-only APIs (ListOffsets 2, OffsetFetch 9, FindCoordinator 10; ADR-0015
 * section 3a): {@code fault.before-apply.hold.api-N.signal} and {@code fault.before-send.withhold.api-N.signal}. A read has
 * no effect a state witness could show, so the witness is the client: a request written by hand on a connection of its own,
 * whose answer is awaited.
 *
 * <ul>
 *   <li>a held request is not answered while it is held; released (twice: the second release returns the established
 *       outcome), it is answered with the genuine answer, once, and the trace shows the hold established at
 *       {@code BEFORE_APPLY}, exactly one {@code RequestHoldResolved(RELEASED)} caused by it, and only then the response;
 *   <li>a withheld response: the request is handled while the client waits, the client sees nothing until the release,
 *       which is recorded before the response is written, and the trace shows {@code ResponseWithheld} then
 *       {@code ResponseReleased(RELEASED)}.
 * </ul>
 *
 * <p>Loss of the connection and the close of the session resolve a hold the same way for every API, so they are proven once,
 * on the APIs with an effect, by {@link HoldContract}.
 */
public interface ReadHoldContract extends ObservationFixture {

    /**
     * The APIs this contract drives, whose hold is released on signal only and proven by the client that waits: the read-only
     * ListOffsets (2), OffsetFetch (9) and FindCoordinator (10), and Fetch (1), JoinGroup (11), Heartbeat (12), CreateTopics (19),
     * DeleteTopics (20), InitProducerId (22), AddPartitionsToTxn (24) and TxnOffsetCommit (28).
     */
    Set<Integer> READ_APIS = Set.of(1, 2, 3, 9, 10, 11, 12, 18, 19, 20, 22, 24, 28);

    Pattern READ_REQUEST_HOLD = Pattern.compile("fault\\.before-apply\\.hold\\.api-(1|2|3|9|10|11|12|18|19|20|22|24|28)\\.signal");
    Pattern READ_RESPONSE_HOLD = Pattern.compile("fault\\.before-send\\.withhold\\.api-(1|2|3|9|10|11|12|18|19|20|22|24|28)\\.signal");

    /** A hold on a read released by itself after a bound, besides on signal. */
    Pattern READ_REQUEST_HOLD_BOUND = Pattern.compile("fault\\.before-apply\\.hold\\.api-(1|2|3|9|10|11|12|18|19|20|22|24|28)\\.bound");
    Pattern READ_RESPONSE_HOLD_BOUND = Pattern.compile("fault\\.before-send\\.withhold\\.api-(1|2|3|9|10|11|12|18|19|20|22|24|28)\\.bound");

    /** The release bound of the timed tests: longer than {@link #QUIET}, so a client is shown not to be answered before it. */
    Duration READ_BOUND = Duration.ofMillis(1500);

    /** Long enough that a client that was going to be answered would have been, short enough to be cheap. */
    Duration QUIET = Duration.ofMillis(700);

    /** One read request started by hand on a connection of its own, whose answer is awaited. */
    interface PendingRead {

        /** Whether the client has been answered or has lost its connection. */
        boolean finished();

        /** Waits for the client to be answered or to lose its connection, and whether it was answered. */
        boolean awaitAnswered(Duration timeout);

        /** The correlation id the request carried. */
        int correlation();

        /** The correlation id the answer carried, once it was answered. */
        Optional<Integer> answeredCorrelation();
    }

    /** How a backend's test class sends a read request by hand. */
    interface ReadHoldTraffic extends TrafficClock {

        long lastRecordedSequence(ClusterSession session);

        /**
         * Sends one request of {@code api} (2: ListOffsets of {@code contract-topic}-0, 9: OffsetFetch of a group, 10:
         * FindCoordinator of a group, and the requests of the other APIs of {@link #READ_APIS}, each of a resource of its own)
         * on a connection no other request uses, and returns once it was sent.
         */
        PendingRead start(ClusterSession session, int api);
    }

    default Optional<ReadHoldTraffic> readHoldTraffic() {
        return Optional.empty();
    }

    /** Whether {@code capability} is a hold cell of a read-only API. */
    static boolean isReadHoldId(CapabilityId capability) {
        return READ_REQUEST_HOLD.matcher(capability.value()).matches()
                || READ_RESPONSE_HOLD.matcher(capability.value()).matches()
                || READ_REQUEST_HOLD_BOUND.matcher(capability.value()).matches()
                || READ_RESPONSE_HOLD_BOUND.matcher(capability.value()).matches();
    }

    private ReadHoldTraffic requireReadHoldTraffic() {
        return readHoldTraffic().orElseThrow(() -> new AssertionError(
                "the backend advertises a hold on a read but its test class supplies no ReadHoldTraffic to prove it"));
    }

    private Set<Integer> apisOf(Pattern cell) {
        Set<Integer> apis = new TreeSet<>();
        for (CapabilityId id : createBackend().capabilities().supported()) {
            Matcher m = cell.matcher(id.value());
            if (m.matches()) {
                apis.add(Integer.parseInt(m.group(1)));
            }
        }
        return apis;
    }

    private static RequestSelector selector(int api) {
        return new RequestSelector(new KafkaApiKey((short) api), Optional.empty(), Optional.empty(), Optional.empty(),
                new Occurrence(1, OccurrenceScope.CLUSTER));
    }

    private void requireEvidence(boolean response) {
        requireObservation();
        requireArming();
        Set<CapabilityId> have = createBackend().capabilities().supported();
        List<CapabilityId> needed = List.of(
                ObservationCapabilities.FAULT_APPLIED,
                ObservationCapabilities.REQUEST_OBSERVED,
                ObservationCapabilities.RULE_MATCHED,
                ObservationCapabilities.REQUEST_CONNECTION,
                response ? ObservationCapabilities.RESPONSE_WITHHELD : ObservationCapabilities.REQUEST_HOLD_RESOLVED,
                response ? ObservationCapabilities.RESPONSE_RELEASED : ObservationCapabilities.REQUEST_HOLD_RESOLVED);
        assertThat(needed.stream().filter(c -> !have.contains(c)).toList())
                .as("a hold on a read is advertised only together with the events that record it").isEmpty();
    }

    private <T extends ScenarioEvent> T await(ObservationProbe probe, Class<T> type, String what) {
        return probe.awaitFirst(type, observationTimeout()).orElseThrow(() -> new AssertionError(
                what + ": " + type.getSimpleName() + " was never recorded; trace: " + probe.events()));
    }

    @Test
    default void aHeldReadIsNotAnsweredUntilReleasedAndIsThenAnsweredOnceWithItsOwnAnswer() {
        Set<Integer> apis = apisOf(READ_REQUEST_HOLD);
        Assumptions.assumeFalse(apis.isEmpty(), "no hold on a read is advertised");
        requireEvidence(false);
        ReadHoldTraffic traffic = requireReadHoldTraffic();
        for (int api : apis) {
            FaultRule rule = new FaultRule(new RuleId("hold-read-" + api), selector(api), RequestPhase.BEFORE_APPLY,
                    new RuleAction.HoldRequest());
            assertThat(FaultCapabilities.required(rule).stream().map(CapabilityId::value))
                    .contains("fault.before-apply.hold.api-" + api + ".signal");
            try (ClusterSession session = createBackend().start(sampleSpec())) {
                ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.startOfSession());
                session.faults().arm(rule);

                PendingRead pending = traffic.start(session, api);
                ScenarioEvent.FaultApplied held = await(probe, ScenarioEvent.FaultApplied.class, api + ": the hold");

                assertThat(held.ruleId()).isEqualTo(rule.id());
                assertThat(held.phase()).as("%d: a hold is established before the request is applied", api)
                        .isEqualTo(RequestPhase.BEFORE_APPLY);
                assertThat(pending.awaitAnswered(QUIET)).as("%d: the client is not answered while its request is held", api).isFalse();
                assertThat(probe.events()).as("%d: nothing is resolved while the request is held", api)
                        .noneMatch(e -> e instanceof ScenarioEvent.RequestHoldResolved);

                List<HoldOutcome> first = session.faults().release(rule.id());
                List<HoldOutcome> second = session.faults().release(rule.id());

                assertThat(first).as("%d: one hold, released", api).singleElement().satisfies(o -> {
                    assertThat(o.state()).isEqualTo(HoldState.RELEASED);
                    assertThat(o.cause()).isEqualTo(HoldCause.RELEASE_REQUESTED);
                    assertThat(o.request()).isEqualTo(held.requestId());
                });
                assertThat(second).as("%d: a repeated release returns the established outcome", api).isEqualTo(first);
                assertThat(pending.awaitAnswered(observationTimeout()))
                        .as("%d: the client is answered once the request is released", api).isTrue();
                assertThat(pending.answeredCorrelation()).as("%d: with the answer to its own request", api)
                        .contains(pending.correlation());

                ScenarioEvent.RequestHoldResolved resolved = await(probe, ScenarioEvent.RequestHoldResolved.class,
                        api + ": the resolution of the hold");
                assertThat(resolved.state()).isEqualTo(HoldState.RELEASED);
                assertThat(resolved.cause()).isEqualTo(HoldCause.RELEASE_REQUESTED);
                assertThat(resolved.requestId()).isEqualTo(held.requestId());
                assertThat(resolved.holdId()).isEqualTo(first.get(0).hold());
                assertThat(resolved.causedBy()).as("%d: the resolution is caused by the hold's FaultApplied", api)
                        .contains(held.eventId());
                assertThat(probe.events().stream().filter(e -> e instanceof ScenarioEvent.RequestHoldResolved))
                        .as("%d: exactly one resolution", api).hasSize(1);
                assertThat(held.sequence()).isLessThan(resolved.sequence());
                if (createBackend().capabilities().supports(ObservationCapabilities.RESPONSE_WRITTEN)) {
                    assertThat(probe.awaitMatching(events -> events.stream().anyMatch(
                            e -> e instanceof ScenarioEvent.ResponseWritten w && w.requestId().equals(held.requestId())),
                            observationTimeout()))
                            .as("%d: the response of the released request is recorded", api).isTrue();
                    ScenarioEvent.ResponseWritten written = probe.events().stream()
                            .filter(e -> e instanceof ScenarioEvent.ResponseWritten w && w.requestId().equals(held.requestId()))
                            .map(e -> (ScenarioEvent.ResponseWritten) e)
                            .findFirst()
                            .orElseThrow();
                    assertThat(written.sequence()).as("%d: a released request is answered after its resolution", api)
                            .isGreaterThan(resolved.sequence());
                }
                ObservationAsserts.assertOrderAndCausality(probe.events());
                ObservationAsserts.validTrace(probe.events());
            }
        }
    }

    @Test
    default void aWithheldReadAnswerIsNotWrittenUntilReleasedAndIsThenTheGenuineAnswer() {
        Set<Integer> apis = apisOf(READ_RESPONSE_HOLD);
        Assumptions.assumeFalse(apis.isEmpty(), "no withheld answer on a read is advertised");
        requireEvidence(true);
        ReadHoldTraffic traffic = requireReadHoldTraffic();
        for (int api : apis) {
            FaultRule rule = new FaultRule(new RuleId("withhold-read-" + api), selector(api), RequestPhase.BEFORE_SEND,
                    new RuleAction.WithholdResponse());
            assertThat(FaultCapabilities.required(rule).stream().map(CapabilityId::value))
                    .contains("fault.before-send.withhold.api-" + api + ".signal");
            try (ClusterSession session = createBackend().start(sampleSpec())) {
                ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.startOfSession());
                session.faults().arm(rule);

                PendingRead pending = traffic.start(session, api);
                ScenarioEvent.ResponseWithheld withheld = await(probe, ScenarioEvent.ResponseWithheld.class,
                        api + ": the withholding");

                assertThat(withheld.ruleId()).isEqualTo(rule.id());
                assertThat(pending.awaitAnswered(QUIET)).as("%d: the client sees nothing while the answer is withheld", api).isFalse();

                List<HoldOutcome> first = session.faults().release(rule.id());
                List<HoldOutcome> second = session.faults().release(rule.id());

                assertThat(first).as("%d: one withheld answer, released", api).singleElement()
                        .satisfies(o -> assertThat(o.state()).isEqualTo(HoldState.RELEASED));
                assertThat(second).as("%d: a repeated release returns the established outcome", api).isEqualTo(first);
                assertThat(pending.awaitAnswered(observationTimeout()))
                        .as("%d: the client is answered once the answer is released", api).isTrue();
                assertThat(pending.answeredCorrelation()).as("%d: with the answer to its own request", api)
                        .contains(pending.correlation());

                ScenarioEvent.ResponseReleased released = await(probe, ScenarioEvent.ResponseReleased.class,
                        api + ": the release");
                assertThat(released.state()).isEqualTo(HoldState.RELEASED);
                assertThat(released.requestId()).isEqualTo(withheld.requestId());
                assertThat(withheld.sequence()).as("%d: withheld before released", api).isLessThan(released.sequence());
                assertThat(probe.events().stream().filter(e -> e instanceof ScenarioEvent.ResponseReleased))
                        .as("%d: exactly one release", api).hasSize(1);
                ObservationAsserts.assertOrderAndCausality(probe.events());
                ObservationAsserts.validTrace(probe.events());
            }
        }
    }

    /**
     * A bound release on a read: nobody releases the hold, the bound does. The client is not answered before the bound and is
     * answered once after it, with its own answer, and the trace records the resolution as {@code BOUND_EXPIRED}. A clock, so only
     * bounds are asserted, never an exact interleaving.
     */
    @Test
    default void aHeldReadReleasesItselfAfterItsBoundAndIsAnsweredOnce() {
        Set<Integer> apis = apisOf(READ_REQUEST_HOLD_BOUND);
        Assumptions.assumeFalse(apis.isEmpty(), "no bound hold on a read is advertised");
        requireEvidence(false);
        ReadHoldTraffic traffic = requireReadHoldTraffic();
        for (int api : apis) {
            FaultRule rule = new FaultRule(new RuleId("timed-read-" + api), selector(api), RequestPhase.BEFORE_APPLY,
                    RuleAction.HoldRequest.after(READ_BOUND));
            assertThat(FaultCapabilities.required(rule).stream().map(CapabilityId::value))
                    .contains("fault.before-apply.hold.api-" + api + ".bound");
            try (ClusterSession session = createBackend().start(sampleSpec())) {
                ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.startOfSession());
                session.faults().arm(rule);

                PendingRead pending = traffic.start(session, api);
                ScenarioEvent.FaultApplied held = await(probe, ScenarioEvent.FaultApplied.class, api + ": the hold");
                assertThat(pending.awaitAnswered(QUIET)).as("%d: not answered before the bound", api).isFalse();
                assertThat(pending.awaitAnswered(observationTimeout().plus(READ_BOUND)))
                        .as("%d: answered once the bound has passed, though nobody released it", api).isTrue();
                assertThat(pending.answeredCorrelation()).as("%d: with the answer to its own request", api).contains(pending.correlation());

                ScenarioEvent.RequestHoldResolved resolved = await(probe, ScenarioEvent.RequestHoldResolved.class,
                        api + ": the resolution of the hold");
                assertThat(resolved.state()).isEqualTo(HoldState.RELEASED);
                assertThat(resolved.cause()).as("%d: the bound released it, not a signal", api).isEqualTo(HoldCause.BOUND_EXPIRED);
                assertThat(resolved.requestId()).isEqualTo(held.requestId());
                assertThat(probe.events().stream().filter(e -> e instanceof ScenarioEvent.RequestHoldResolved))
                        .as("%d: exactly one resolution", api).hasSize(1);
                ObservationAsserts.assertOrderAndCausality(probe.events());
            }
        }
    }

    @Test
    default void aWithheldReadAnswerIsWrittenByItselfAfterItsBound() {
        Set<Integer> apis = apisOf(READ_RESPONSE_HOLD_BOUND);
        Assumptions.assumeFalse(apis.isEmpty(), "no bound withholding on a read is advertised");
        requireEvidence(true);
        ReadHoldTraffic traffic = requireReadHoldTraffic();
        for (int api : apis) {
            FaultRule rule = new FaultRule(new RuleId("timed-withhold-" + api), selector(api), RequestPhase.BEFORE_SEND,
                    RuleAction.WithholdResponse.after(READ_BOUND));
            assertThat(FaultCapabilities.required(rule).stream().map(CapabilityId::value))
                    .contains("fault.before-send.withhold.api-" + api + ".bound");
            try (ClusterSession session = createBackend().start(sampleSpec())) {
                ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.startOfSession());
                session.faults().arm(rule);

                PendingRead pending = traffic.start(session, api);
                ScenarioEvent.ResponseWithheld withheld = await(probe, ScenarioEvent.ResponseWithheld.class, api + ": the withholding");
                assertThat(pending.awaitAnswered(QUIET)).as("%d: nothing is written before the bound", api).isFalse();
                assertThat(pending.awaitAnswered(observationTimeout().plus(READ_BOUND)))
                        .as("%d: the answer is written once the bound has passed, though nobody released it", api).isTrue();
                assertThat(pending.answeredCorrelation()).as("%d: with the answer to its own request", api).contains(pending.correlation());

                ScenarioEvent.ResponseReleased released = await(probe, ScenarioEvent.ResponseReleased.class, api + ": the release");
                assertThat(released.state()).isEqualTo(HoldState.RELEASED);
                assertThat(released.cause()).as("%d: the bound released it, not a signal", api).isEqualTo(HoldCause.BOUND_EXPIRED);
                assertThat(released.requestId()).isEqualTo(withheld.requestId());
                ObservationAsserts.assertOrderAndCausality(probe.events());
            }
        }
    }

    @Test
    default void theReadHoldCellsAreEverySignalReleasedCellOfTheReadOnlyApis() {
        List<String> ids = createBackend().capabilities().supported().stream()
                .map(CapabilityId::value)
                .filter(v -> v.matches("fault\\.(before-apply\\.hold|before-send\\.withhold)\\.api-(1|2|3|9|10|11|12|18|19|20|22|24|28)\\..*"))
                .sorted(Comparator.naturalOrder())
                .toList();
        Assumptions.assumeFalse(ids.isEmpty(), "no hold on a read is advertised");
        assertThat(ids).as("a hold on a read is released on signal or by its bound, the two cells this contract proves; the retention "
                        + "cell (survive-peer-close) is the opt-in policy of the same signal hold, proven by RetainedResponseContract")
                .allMatch(v -> v.endsWith(".signal") || v.endsWith(".bound") || v.endsWith(".survive-peer-close"));
    }
}
