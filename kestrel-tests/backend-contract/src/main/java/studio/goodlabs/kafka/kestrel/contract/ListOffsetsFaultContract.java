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
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;

/**
 * Proves the faults a backend advertises on ListOffsets (API 2, D5a-09): {@code fault.before-apply.error.api-2.code-N}.
 * ListOffsets is selected by API and occurrence only (the engine does not extract its topics), counted across the
 * cluster. With ordinary traffic from {@link ListOffsetsTraffic}:
 *
 * <ul>
 *   <li>Given a rule that fails the 2nd ListOffsets with error E, when a client asks for the end offsets three times,
 *       then the first is answered, the second is told E (a retriable E is retried by the client, which then gets its
 *       answer), the rule fires once on that request, and it is matched once and nowhere else;
 *   <li>a rule whose occurrence is never reached is never matched and applies nothing.
 * </ul>
 *
 * <p>A cell the backend does not advertise is refused with {@link BackendError.CapabilityMissing} naming exactly the
 * ids it lacks, never armed and ignored.
 */
public interface ListOffsetsFaultContract extends ObservationFixture {

    KafkaApiKey LISTOFFSETS_API = KafkaApiKey.of(2);

    /** The errors a Kafka client retries by itself when it asks for offsets: it refreshes metadata and asks again. */
    Set<Integer> LISTOFFSETS_RETRIED = Set.of(3, 5, 6, 74, 78);

    Pattern LISTOFFSETS_ERROR = Pattern.compile("fault\\.([a-z-]+)\\.error\\.api-2\\.code-(neg)?(\\d+)");

    /** How a backend's test class makes the backend handle ListOffsets: an unmodified client asking for end offsets. */
    interface ListOffsetsTraffic {

        long lastRecordedSequence(ClusterSession session);

        /** Brings the client up before a rule is armed, so a later call puts only its ListOffsets in the trace. */
        void prepare(ClusterSession session);

        /** One request for the end offset of {@code contract-topic}, partition 0. A retriable error is retried by the client. */
        Listed list(ClusterSession session);
    }

    /** What the client was told: it got its offset, or the Kafka error it surfaced. */
    record Listed(boolean ok, OptionalInt errorCode) {
        public static Listed succeeded() {
            return new Listed(true, OptionalInt.empty());
        }

        public static Listed error(int code) {
            return new Listed(false, OptionalInt.of(code));
        }
    }

    default Optional<ListOffsetsTraffic> listOffsetsTraffic() {
        return Optional.empty();
    }

    static boolean isListOffsetsId(CapabilityId capability) {
        return LISTOFFSETS_ERROR.matcher(capability.value()).matches();
    }

    private ListOffsetsTraffic requireListOffsetsTraffic() {
        return listOffsetsTraffic().orElseThrow(() -> new AssertionError(
                "the backend advertises a ListOffsets fault but its test class supplies no ListOffsetsTraffic to prove it"));
    }

    private List<Integer> listOffsetsCodes() {
        List<Integer> codes = new ArrayList<>();
        createBackend().capabilities().supported().stream()
                .map(CapabilityId::value)
                .sorted(Comparator.naturalOrder())
                .forEach(id -> {
                    Matcher m = LISTOFFSETS_ERROR.matcher(id);
                    if (m.matches() && m.group(1).equals("before-apply")) {
                        codes.add((m.group(2) == null ? 1 : -1) * Integer.parseInt(m.group(3)));
                    }
                });
        return codes;
    }

    private static FaultRule failing(String id, int nth, int code, RequestPhase phase) {
        return new FaultRule(
                new RuleId(id),
                new RequestSelector(LISTOFFSETS_API, Optional.empty(), Optional.empty(), Optional.empty(),
                        new Occurrence(nth, OccurrenceScope.CLUSTER)),
                phase,
                new RuleAction.ReturnError(KafkaErrorCode.of(code)));
    }

    private ObservationProbe armAndWatch(ClusterSession session, FaultRule rule) {
        ArmedRule armed = session.faults().arm(rule);
        return ObservationProbe.subscribe(session, ReplayPosition.from(armed.replayCursor().getAsLong()));
    }

    private List<ScenarioEvent> settled(ListOffsetsTraffic traffic, ClusterSession session, ObservationProbe probe) {
        long boundary = traffic.lastRecordedSequence(session);
        assertThat(probe.awaitSequence(boundary, observationTimeout()))
                .as("the trace is delivered up to the last event of the traffic (%d); subscription error: %s; delivered so far: %d events",
                        boundary, probe.error(), probe.events().size())
                .isTrue();
        return probe.events();
    }

    @Test
    default void everyAdvertisedErrorFailsTheNthListOffsetsAndTheRuleFiresOnce() {
        List<Integer> codes = listOffsetsCodes();
        Assumptions.assumeFalse(codes.isEmpty(), "no ListOffsets error is advertised");
        requireObservation();
        requireArming();
        ListOffsetsTraffic traffic = requireListOffsetsTraffic();

        for (int code : codes) {
            String id = "fault.before-apply.error.api-2.code-" + code;
            FaultRule rule = failing("list-" + code, 2, code, RequestPhase.BEFORE_APPLY);
            assertThat(FaultCapabilities.required(rule).stream().map(CapabilityId::value))
                    .as("the rule built for %s must need that capability", id).contains(id);
            try (ClusterSession session = createBackend().start(sampleSpec())) {
                traffic.prepare(session);
                ObservationProbe probe = armAndWatch(session, rule);

                assertThat(traffic.list(session).ok()).as("%s: the first request is not the 2nd", id).isTrue();
                settled(traffic, session, probe);
                Listed second = traffic.list(session);
                if (LISTOFFSETS_RETRIED.contains(code)) {
                    assertThat(second.ok()).as("%s: the client retries a retriable error by itself and is answered", id).isTrue();
                } else {
                    assertThat(second.errorCode()).as("%s: what the client was told", id).hasValue(code);
                }

                List<ScenarioEvent> trace = settled(traffic, session, probe);
                List<ScenarioEvent.FaultApplied> applied = trace.stream()
                        .filter(e -> e instanceof ScenarioEvent.FaultApplied)
                        .map(e -> (ScenarioEvent.FaultApplied) e)
                        .toList();
                assertThat(applied).as("%s: the rule fires once", id).hasSize(1);
                ScenarioEvent.FaultApplied fault = applied.get(0);
                assertThat(fault.ruleId()).isEqualTo(rule.id());
                assertThat(fault.phase()).isEqualTo(RequestPhase.BEFORE_APPLY);
                assertThat(trace)
                        .as("%s: matched once, on the request it was applied to", id)
                        .filteredOn(e -> e instanceof ScenarioEvent.RuleMatched)
                        .hasSize(1)
                        .allMatch(e -> ((ScenarioEvent.RuleMatched) e).requestId().equals(fault.requestId()));
                assertThat(trace)
                        .as("%s: the faulted request is a ListOffsets", id)
                        .anyMatch(e -> e instanceof ScenarioEvent.RequestObserved r
                                && r.requestId().equals(fault.requestId())
                                && r.api().equals(KnownKafkaIds.LIST_OFFSETS));
                ObservationAsserts.assertCausalityOfWindow(session, trace);

                assertThat(traffic.list(session).ok()).as("%s: the rule fired once, so the next request is answered", id).isTrue();
            }
        }
    }

    @Test
    default void aListOffsetsRuleWhoseOccurrenceIsNeverReachedIsNeverMatched() {
        List<Integer> codes = listOffsetsCodes();
        Assumptions.assumeFalse(codes.isEmpty(), "no ListOffsets error is advertised");
        requireObservation();
        requireArming();
        ListOffsetsTraffic traffic = requireListOffsetsTraffic();
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            traffic.prepare(session);
            ObservationProbe probe = armAndWatch(session, failing("never", 1000, codes.get(0), RequestPhase.BEFORE_APPLY));

            assertThat(traffic.list(session).ok()).isTrue();
            assertThat(traffic.list(session).ok()).isTrue();

            assertThat(settled(traffic, session, probe))
                    .as("the 1000th request never came, so nothing is recorded as matched or applied")
                    .noneMatch(e -> e instanceof ScenarioEvent.RuleMatched || e instanceof ScenarioEvent.FaultApplied);
        }
    }

    @Test
    default void whatTheBackendCannotProveOnListOffsetsIsRefusedNamingExactlyTheMissingIds() {
        requireArming();
        Set<CapabilityId> have = createBackend().capabilities().supported();
        Map<String, FaultRule> cells = Map.of(
                "an error answered after the request was applied",
                failing("after", 1, 3, RequestPhase.AFTER_APPLY_BEFORE_RESPONSE),
                "an error code no contract proves",
                failing("unproven", 1, 4242, RequestPhase.BEFORE_APPLY));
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
