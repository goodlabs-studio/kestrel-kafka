// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultCapabilities;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;

/**
 * Proves the faults a backend advertises on OffsetFetch (API 10, D4-01):
 * {@code fault.before-apply.error.api-9.code-N} and the predicate {@code fault.match.api-9.group}. With
 * ordinary traffic from {@link OffsetFetchTraffic}:
 *
 * <ul>
 *   <li>Given a rule that fails the 2nd discovery of group G with error E, when another group and then G
 *       look up their coordinator, then the other group is untouched, G's first lookup succeeds, the second is
 *       told E (a retriable E is retried by the client, which then learns the coordinator), and the rule fires
 *       once;
 *   <li>the trace shows the rule armed, matched and applied at {@code BEFORE_APPLY} on an OffsetFetch
 *       request, in causal order, and nothing else is matched or applied;
 *   <li>a rule that selects a group nobody uses is never matched.
 * </ul>
 *
 * <p>A cell the backend does not advertise (an answer after the request was applied, a code no contract proves)
 * is refused with {@link BackendError.CapabilityMissing} naming exactly the ids it lacks, never armed and
 * ignored.
 */
public interface OffsetFetchFaultContract extends ObservationFixture {

    String OFFSETFETCH_GROUP = "offset-fetch-group";
    String OFFSETFETCH_OTHER_GROUP = "offset-fetch-other";

    /** The errors a Kafka client retries by itself when it fetches offsets: loading, not available, or not the coordinator. */
    Set<Integer> OFFSETFETCH_RETRIED = Set.of(14, 15, 16, 88);

    Pattern OFFSETFETCH_ERROR = Pattern.compile("fault\\.([a-z-]+)\\.error\\.api-9\\.code-(neg)?(\\d+)");
    Pattern OFFSETFETCH_MATCH = Pattern.compile("fault\\.match\\.api-9\\.[a-z-]+");

    /**
     * How a backend's test class makes the backend handle coordinator discovery: for a real backend an
     * unmodified Kafka client asking who coordinates a group.
     */
    interface OffsetFetchTraffic {

        /** The sequence of the last event recorded for {@code session}, read after a stimulus has returned. */
        long lastRecordedSequence(ClusterSession session);

        /**
         * Brings the client of {@code group} up and makes the group exist, so that what a later {@link #fetch} puts in
         * the trace is the fetch alone and not the burst of requests a new client makes. Called before a rule is armed,
         * because a backend retains a bounded number of events and a subscriber that has to take the burst can fall behind.
         */
        void prepare(ClusterSession session, String group);

        /**
         * One lookup of the coordinator of {@code group} by a client that stays connected between calls, so the
         * trace of a lookup is the OffsetFetch requests it caused. A client retries a retriable error itself,
         * so for such an error the result is the answer of the retry.
         */
        Fetched fetch(ClusterSession session, String group);
    }

    /** What a lookup looked like from the client: the coordinator it learned, or the Kafka error it was told. */
    record Fetched(boolean ok, OptionalInt errorCode) {
        public static Fetched succeeded() {
            return new Fetched(true, OptionalInt.empty());
        }

        public static Fetched error(int code) {
            return new Fetched(false, OptionalInt.of(code));
        }
    }

    default Optional<OffsetFetchTraffic> offsetFetchTraffic() {
        return Optional.empty();
    }

    /** Whether {@code capability} is a fault capability of OffsetFetch (API 10), proven by this contract. */
    static boolean isOffsetFetchId(CapabilityId capability) {
        String id = capability.value();
        return OFFSETFETCH_ERROR.matcher(id).matches() || OFFSETFETCH_MATCH.matcher(id).matches();
    }

    private OffsetFetchTraffic requireOffsetFetchTraffic() {
        return offsetFetchTraffic().orElseThrow(() -> new AssertionError(
                "the backend advertises an OffsetFetch fault but its test class supplies no "
                        + "OffsetFetchTraffic to prove it"));
    }

    private List<Integer> beforeApplyCodes() {
        List<Integer> codes = new ArrayList<>();
        createBackend().capabilities().supported().stream()
                .map(CapabilityId::value)
                .sorted(Comparator.naturalOrder())
                .forEach(id -> {
                    Matcher m = OFFSETFETCH_ERROR.matcher(id);
                    if (m.matches() && m.group(1).equals("before-apply")) {
                        codes.add((m.group(2) == null ? 1 : -1) * Integer.parseInt(m.group(3)));
                    }
                });
        return codes;
    }

    private static RequestSelector selector(String group, int nth) {
        return RequestSelector.ofGroup(KnownKafkaIds.OFFSET_FETCH, group, new Occurrence(nth, OccurrenceScope.CLUSTER));
    }

    private static FaultRule failing(String id, String group, int nth, int code) {
        return new FaultRule(
                new RuleId(id), selector(group, nth), RequestPhase.BEFORE_APPLY,
                new RuleAction.ReturnError(KafkaErrorCode.of(code)));
    }

    private ObservationProbe armAndWatch(ClusterSession session, FaultRule rule) {
        ArmedRule armed = session.faults().arm(rule);
        return ObservationProbe.subscribe(session, ReplayPosition.from(armed.replayCursor().getAsLong()));
    }

    private List<ScenarioEvent> trace(OffsetFetchTraffic traffic, ClusterSession session, ObservationProbe probe) {
        long boundary = traffic.lastRecordedSequence(session);
        assertThat(probe.awaitSequence(boundary, observationTimeout()))
                .as("the trace is delivered up to the last event of the traffic (%d); subscription error: %s; delivered so far: %d events",
                        boundary, probe.error(), probe.events().size())
                .isTrue();
        return probe.events();
    }

    @Test
    default void everyAdvertisedErrorFailsTheNthOffsetFetchOfItsGroup() {
        List<Integer> codes = beforeApplyCodes();
        Assumptions.assumeFalse(codes.isEmpty(), "no OffsetFetch error is advertised");
        requireObservation();
        requireArming();
        OffsetFetchTraffic traffic = requireOffsetFetchTraffic();

        for (int code : codes) {
            String id = "fault.before-apply.error.api-9.code-" + code;
            FaultRule rule = failing("fetch-" + code, OFFSETFETCH_GROUP, 2, code);
            assertThat(FaultCapabilities.required(rule).stream().map(CapabilityId::value))
                    .as("the rule built for %s must need that capability and the group predicate", id)
                    .contains(id, "fault.match.api-9.group");
            try (ClusterSession session = createBackend().start(sampleSpec())) {
                traffic.prepare(session, OFFSETFETCH_GROUP);
                traffic.prepare(session, OFFSETFETCH_OTHER_GROUP);
                ObservationProbe probe = armAndWatch(session, rule);

                assertThat(traffic.fetch(session, OFFSETFETCH_OTHER_GROUP).ok())
                        .as("%s: another group is untouched and is not counted", id).isTrue();
                assertThat(traffic.fetch(session, OFFSETFETCH_GROUP).ok())
                        .as("%s: the first discovery of the group is not the 2nd", id).isTrue();
                Fetched second = traffic.fetch(session, OFFSETFETCH_GROUP);
                if (OFFSETFETCH_RETRIED.contains(code)) {
                    assertThat(second.ok())
                            .as("%s: the client retries a retriable error by itself and learns the coordinator", id)
                            .isTrue();
                } else {
                    assertThat(second.errorCode()).as("%s: what the client was told", id).hasValue(code);
                }

                List<ScenarioEvent> trace = trace(traffic, session, probe);
                List<ScenarioEvent.FaultApplied> applied = trace.stream()
                        .filter(e -> e instanceof ScenarioEvent.FaultApplied)
                        .map(e -> (ScenarioEvent.FaultApplied) e)
                        .toList();
                assertThat(applied).as("%s: the rule fires once", id).hasSize(1);
                ScenarioEvent.FaultApplied fault = applied.get(0);
                assertThat(fault.ruleId()).isEqualTo(rule.id());
                assertThat(fault.phase()).isEqualTo(RequestPhase.BEFORE_APPLY);
                assertThat(trace)
                        .as("%s: the rule is matched once, on the request it was applied to", id)
                        .filteredOn(e -> e instanceof ScenarioEvent.RuleMatched)
                        .hasSize(1)
                        .allMatch(e -> ((ScenarioEvent.RuleMatched) e).requestId().equals(fault.requestId()));
                assertThat(trace)
                        .as("%s: the faulted request is an OffsetFetch", id)
                        .anyMatch(e -> e instanceof ScenarioEvent.RequestObserved r
                                && r.requestId().equals(fault.requestId())
                                && r.api().equals(KnownKafkaIds.OFFSET_FETCH));
                ObservationAsserts.assertCausalityOfWindow(session, trace);

                assertThat(traffic.fetch(session, OFFSETFETCH_GROUP).ok())
                        .as("%s: the rule fires once, so the next discovery succeeds", id).isTrue();
            }
        }
    }

    @Test
    default void anOffsetFetchRuleForAGroupNobodyFetchesIsNeverMatched() {
        List<Integer> codes = beforeApplyCodes();
        Assumptions.assumeFalse(codes.isEmpty(), "no OffsetFetch error is advertised");
        requireObservation();
        requireArming();
        OffsetFetchTraffic traffic = requireOffsetFetchTraffic();
        FaultRule rule = failing("nobody", "a-group-nobody-fetches", 1, codes.get(0));
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            traffic.prepare(session, OFFSETFETCH_GROUP);
            ObservationProbe probe = armAndWatch(session, rule);

            assertThat(traffic.fetch(session, OFFSETFETCH_GROUP).ok()).isTrue();
            assertThat(traffic.fetch(session, OFFSETFETCH_GROUP).ok()).isTrue();

            assertThat(trace(traffic, session, probe))
                    .as("the rule never matched, so nothing is recorded as matched or applied")
                    .noneMatch(e -> e instanceof ScenarioEvent.RuleMatched || e instanceof ScenarioEvent.FaultApplied);
        }
    }

    @Test
    default void whatTheBackendCannotProveOnOffsetFetchIsRefusedNamingExactlyTheMissingIds() {
        requireArming();
        Set<CapabilityId> have = createBackend().capabilities().supported();
        Map<String, FaultRule> cells = Map.of(
                "an error answered after the lookup was applied",
                new FaultRule(new RuleId("after"), selector(OFFSETFETCH_GROUP, 1), RequestPhase.AFTER_APPLY_BEFORE_RESPONSE,
                        new RuleAction.ReturnError(KafkaErrorCode.of(15))),
                "an error code no contract proves",
                failing("unproven", OFFSETFETCH_GROUP, 1, 4242));
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            cells.forEach((what, rule) -> {
                Set<CapabilityId> missing = new HashSet<>(FaultCapabilities.required(rule));
                missing.removeAll(have);
                if (missing.isEmpty()) {
                    return;
                }
                assertThatThrownBy(() -> session.faults().arm(rule))
                        .as("%s is refused, never armed and ignored", what)
                        .isInstanceOfSatisfying(BackendError.CapabilityMissing.class, e ->
                                assertThat(e.missing()).as("it names exactly what the backend lacks").isEqualTo(missing));
            });
        }
    }
}
