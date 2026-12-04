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
 * Proves the faults a backend advertises on Fetch (API 1, D5a-10): {@code fault.before-apply.error.api-1.code-N}, for
 * the one partition {@code contract-topic}-0. With ordinary traffic from {@link FetchTraffic}, an unmodified consumer
 * that starts at offset 0 with no automatic offset reset and reads the three records that were written:
 *
 * <ul>
 *   <li>Given a rule that fails the first Fetch of the partition with error E, a retriable E (the leader moved) is
 *       retried by the client, which still reads all three records; an E the client surfaces
 *       ({@code OFFSET_OUT_OF_RANGE}, a topic authorization failure) is exactly what it is told, and is the
 *       supported way to make a client see an out-of-range position without moving the log;
 *   <li>the rule fires once, on a Fetch request, at {@code BEFORE_APPLY}, matched once on that same request, armed
 *       then matched then applied in sequence order;
 *   <li>a rule whose occurrence is never reached is never matched;
 *   <li>an Observe rule ({@code fault.observe.api-1}) on the partition is matched once by the first Fetch, applies
 *       nothing, and the consumer still reads every record.
 * </ul>
 *
 * <p>A cell the backend does not advertise is refused with {@link BackendError.CapabilityMissing} naming exactly the
 * ids it lacks.
 */
public interface FetchFaultContract extends ObservationFixture {

    int FETCH_RECORDS = 3;
    /**
     * The errors a Kafka consumer retries by itself on a Fetch: it refreshes its metadata and asks again, or, for the session
     * errors 70, 71 and 106 that an answer carries as its own, drops its fetch session and fetches again.
     */
    Set<Integer> FETCH_RETRIED = Set.of(3, 6, 70, 71, 74, 100, 103, 106);

    Pattern FETCH_ERROR = Pattern.compile("fault\\.([a-z-]+)\\.error\\.api-1\\.code-(neg)?(\\d+)");
    Pattern FETCH_OBSERVE = Pattern.compile("fault\\.observe\\.api-1");

    /** How a backend's test class makes the backend handle Fetch: records written, then an unmodified consumer reading them. */
    interface FetchTraffic {

        long lastRecordedSequence(ClusterSession session);

        /** Writes {@code records} records to {@code contract-topic}, partition 0, and returns once they are acknowledged. */
        void seed(ClusterSession session, int records);

        /**
         * A new consumer assigned the partition, starting at offset 0 with no automatic offset reset, polls until it
         * has read {@code records} records or is told an error, which it reports as the Kafka error it was told.
         */
        Read readAll(ClusterSession session, int records);
    }

    /** What the consumer came to know: how many records it read, and the Kafka error that ended the read, if one did. */
    record Read(int records, OptionalInt errorCode) {
        public static Read complete(int records) {
            return new Read(records, OptionalInt.empty());
        }

        public static Read error(int records, int code) {
            return new Read(records, OptionalInt.of(code));
        }
    }

    default Optional<FetchTraffic> fetchTraffic() {
        return Optional.empty();
    }

    static boolean isFetchId(CapabilityId capability) {
        return FETCH_ERROR.matcher(capability.value()).matches() || FETCH_OBSERVE.matcher(capability.value()).matches();
    }

    private FetchTraffic requireFetchTraffic() {
        return fetchTraffic().orElseThrow(() -> new AssertionError(
                "the backend advertises a Fetch fault but its test class supplies no FetchTraffic to prove it"));
    }

    private List<Integer> fetchCodes() {
        List<Integer> codes = new ArrayList<>();
        createBackend().capabilities().supported().stream()
                .map(CapabilityId::value)
                .sorted(Comparator.naturalOrder())
                .forEach(id -> {
                    Matcher m = FETCH_ERROR.matcher(id);
                    if (m.matches() && m.group(1).equals("before-apply") && !RawErrorCodeContract.isRawErrorId(new CapabilityId(id))) {
                        codes.add((m.group(2) == null ? 1 : -1) * Integer.parseInt(m.group(3)));
                    }
                });
        return codes;
    }

    private static FaultRule failing(String id, int nth, int code, RequestPhase phase) {
        return new FaultRule(
                new RuleId(id),
                RequestSelector.of(KnownKafkaIds.FETCH, "contract-topic", 0, new Occurrence(nth, OccurrenceScope.TOPIC_PARTITION)),
                phase,
                new RuleAction.ReturnError(KafkaErrorCode.of(code)));
    }

    private ObservationProbe armAndWatch(ClusterSession session, FaultRule rule) {
        ArmedRule armed = session.faults().arm(rule);
        return ObservationProbe.subscribe(session, ReplayPosition.from(armed.replayCursor().getAsLong()));
    }

    private List<ScenarioEvent> settled(FetchTraffic traffic, ClusterSession session, ObservationProbe probe) {
        long boundary = traffic.lastRecordedSequence(session);
        assertThat(probe.awaitSequence(boundary, observationTimeout()))
                .as("the trace is delivered up to the last event of the traffic (%d); subscription error: %s; delivered so far: %d events",
                        boundary, probe.error(), probe.events().size())
                .isTrue();
        return probe.events();
    }

    @Test
    default void everyAdvertisedErrorFailsTheFirstFetchOfThePartitionAndTheRuleFiresOnce() {
        List<Integer> codes = fetchCodes();
        Assumptions.assumeFalse(codes.isEmpty(), "no Fetch error is advertised");
        requireObservation();
        requireArming();
        FetchTraffic traffic = requireFetchTraffic();

        for (int code : codes) {
            String id = "fault.before-apply.error.api-1.code-" + (code < 0 ? "neg" + -code : String.valueOf(code));
            FaultRule rule = failing("fetch-" + code, 1, code, RequestPhase.BEFORE_APPLY);
            assertThat(FaultCapabilities.required(rule).stream().map(CapabilityId::value))
                    .as("the rule built for %s must need that capability", id).contains(id);
            try (ClusterSession session = createBackend().start(sampleSpec())) {
                traffic.seed(session, FETCH_RECORDS);
                ObservationProbe probe = armAndWatch(session, rule);

                Read read = traffic.readAll(session, FETCH_RECORDS);
                if (FETCH_RETRIED.contains(code)) {
                    assertThat(read.errorCode()).as("%s: the client retried and was not told", id).isEmpty();
                    assertThat(read.records()).as("%s: it still read every record", id).isEqualTo(FETCH_RECORDS);
                } else {
                    assertThat(read.errorCode()).as("%s: what the client was told", id).hasValue(code);
                }

                List<ScenarioEvent> trace = settled(traffic, session, probe);
                List<ScenarioEvent.FaultApplied> applied = trace.stream()
                        .filter(e -> e instanceof ScenarioEvent.FaultApplied)
                        .map(e -> (ScenarioEvent.FaultApplied) e)
                        .toList();
                assertThat(applied).as("%s: the rule fires once", id).hasSize(1);
                assertThat(applied.get(0).phase()).isEqualTo(RequestPhase.BEFORE_APPLY);
                assertThat(trace)
                        .as("%s: the faulted request is a Fetch", id)
                        .anyMatch(e -> e instanceof ScenarioEvent.RequestObserved r
                                && r.requestId().equals(applied.get(0).requestId())
                                && r.api().equals(KnownKafkaIds.FETCH));
                List<ScenarioEvent.RuleMatched> matched = trace.stream()
                        .filter(e -> e instanceof ScenarioEvent.RuleMatched)
                        .map(e -> (ScenarioEvent.RuleMatched) e)
                        .toList();
                assertThat(matched).as("%s: matched once", id).hasSize(1);
                assertThat(matched.get(0).requestId()).isEqualTo(applied.get(0).requestId());
                ScenarioEvent.RuleArmed ruleArmed = trace.stream()
                        .filter(e -> e instanceof ScenarioEvent.RuleArmed)
                        .map(e -> (ScenarioEvent.RuleArmed) e)
                        .findFirst()
                        .orElseThrow(() -> new AssertionError(id + ": no RuleArmed in the trace"));
                assertThat(ruleArmed.sequence()).as("%s: armed, matched, applied, in order", id)
                        .isLessThan(matched.get(0).sequence());
                assertThat(matched.get(0).sequence()).isLessThan(applied.get(0).sequence());
            }
        }
    }

    @Test
    default void aFetchRuleWhoseOccurrenceIsNeverReachedIsNeverMatched() {
        List<Integer> codes = fetchCodes();
        Assumptions.assumeFalse(codes.isEmpty(), "no Fetch error is advertised");
        requireObservation();
        requireArming();
        FetchTraffic traffic = requireFetchTraffic();
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            traffic.seed(session, FETCH_RECORDS);
            ObservationProbe probe = armAndWatch(session, failing("never", 100000, codes.get(0), RequestPhase.BEFORE_APPLY));

            assertThat(traffic.readAll(session, FETCH_RECORDS).records()).isEqualTo(FETCH_RECORDS);

            assertThat(settled(traffic, session, probe))
                    .as("the 100000th Fetch never came, so nothing is recorded as matched or applied")
                    .noneMatch(e -> e instanceof ScenarioEvent.RuleMatched || e instanceof ScenarioEvent.FaultApplied);
        }
    }

    @Test
    default void aFetchOfThePartitionIsObservedWithoutDisturbingTheRead() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(new CapabilityId("fault.observe.api-1")),
                "Fetch observation is not advertised");
        requireObservation();
        requireArming();
        FetchTraffic traffic = requireFetchTraffic();
        FaultRule rule = new FaultRule(
                new RuleId("fetch-observe"),
                RequestSelector.of(KnownKafkaIds.FETCH, "contract-topic", 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)),
                RequestPhase.BEFORE_APPLY,
                new RuleAction.Observe());
        assertThat(FaultCapabilities.required(rule).stream().map(CapabilityId::value))
                .as("the rule must need the observation capability")
                .contains("fault.observe.api-1");
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            traffic.seed(session, FETCH_RECORDS);
            ObservationProbe probe = armAndWatch(session, rule);

            Read read = traffic.readAll(session, FETCH_RECORDS);
            assertThat(read.errorCode()).as("observing tells the client nothing").isEmpty();
            assertThat(read.records()).as("observing loses no record").isEqualTo(FETCH_RECORDS);

            List<ScenarioEvent> trace = settled(traffic, session, probe);
            List<ScenarioEvent.RuleMatched> matched = trace.stream()
                    .filter(e -> e instanceof ScenarioEvent.RuleMatched)
                    .map(e -> (ScenarioEvent.RuleMatched) e)
                    .toList();
            assertThat(matched).as("the first Fetch of the partition is matched once").hasSize(1);
            assertThat(trace)
                    .as("the matched request is a Fetch, and the rule applied nothing")
                    .anyMatch(e -> e instanceof ScenarioEvent.RequestObserved r
                            && r.requestId().equals(matched.get(0).requestId())
                            && r.api().equals(KnownKafkaIds.FETCH))
                    .noneMatch(e -> e instanceof ScenarioEvent.FaultApplied);
        }
    }

    @Test
    default void whatTheBackendCannotProveOnFetchIsRefusedNamingExactlyTheMissingIds() {
        requireArming();
        Set<CapabilityId> have = createBackend().capabilities().supported();
        Map<String, FaultRule> cells = Map.of(
                "an error answered after the fetch was applied", failing("after", 1, 6, RequestPhase.AFTER_APPLY_BEFORE_RESPONSE),
                "an error code no contract proves", failing("unproven", 1, 4242, RequestPhase.BEFORE_APPLY));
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
