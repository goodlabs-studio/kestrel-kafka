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
 * Proves the faults a backend advertises on InitProducerId (API 22, D3-08): {@code fault.before-apply.error.api-22.code-N}.
 * InitProducerId is selected by API and occurrence, counted across the cluster. With ordinary traffic from {@link InitProducerIdTraffic}:
 *
 * <ul>
 *   <li>Given a rule that fails the first InitProducerId with error E, when a new idempotent producer sends a record,
 *       then a retriable E is retried by the client, which gets its producer id and the record is acknowledged, and a
 *       fatal E is what the client is told; the rule fires once on that request, and it is matched once and nowhere
 *       else, and the next new producer is untouched;
 *   <li>a rule whose occurrence is never reached is never matched and applies nothing.
 * </ul>
 *
 * <p>A cell the backend does not advertise is refused with {@link BackendError.CapabilityMissing} naming exactly the
 * ids it lacks, never armed and ignored.
 */
public interface InitProducerIdFaultContract extends ObservationFixture {

    KafkaApiKey INITPID_API = KafkaApiKey.of(22);

    /** The errors a Kafka client retries by itself when it initialises its producer id: it asks again. */
    Set<Integer> INITPID_RETRIED = Set.of(15, 51);

    Pattern INITPID_ERROR = Pattern.compile("fault\\.([a-z-]+)\\.error\\.api-22\\.code-(neg)?(\\d+)");

    /** How a backend's test class makes the backend handle InitProducerId: an unmodified client asking for end offsets. */
    interface InitProducerIdTraffic {

        long lastRecordedSequence(ClusterSession session);

        /**
         * A new idempotent producer, which asks for its producer id on its first send, sends one record to
         * {@code contract-topic} and waits. A retriable error is retried by the client; a fatal one is what it was told.
         */
        Initialized initialize(ClusterSession session);
    }

    /** What the client was told: it got its offset, or the Kafka error it surfaced. */
    record Initialized(boolean ok, OptionalInt errorCode) {
        public static Initialized succeeded() {
            return new Initialized(true, OptionalInt.empty());
        }

        public static Initialized error(int code) {
            return new Initialized(false, OptionalInt.of(code));
        }
    }

    default Optional<InitProducerIdTraffic> initProducerIdTraffic() {
        return Optional.empty();
    }

    static boolean isInitProducerIdId(CapabilityId capability) {
        return INITPID_ERROR.matcher(capability.value()).matches();
    }

    private InitProducerIdTraffic requireInitProducerIdTraffic() {
        return initProducerIdTraffic().orElseThrow(() -> new AssertionError(
                "the backend advertises a InitProducerId fault but its test class supplies no InitProducerIdTraffic to prove it"));
    }

    private List<Integer> initProducerIdCodes() {
        List<Integer> codes = new ArrayList<>();
        createBackend().capabilities().supported().stream()
                .map(CapabilityId::value)
                .sorted(Comparator.naturalOrder())
                .forEach(id -> {
                    Matcher m = INITPID_ERROR.matcher(id);
                    if (m.matches() && m.group(1).equals("before-apply")) {
                        codes.add((m.group(2) == null ? 1 : -1) * Integer.parseInt(m.group(3)));
                    }
                });
        return codes;
    }

    private static FaultRule failing(String id, int nth, int code, RequestPhase phase) {
        return new FaultRule(
                new RuleId(id),
                new RequestSelector(INITPID_API, Optional.empty(), Optional.empty(), Optional.empty(),
                        new Occurrence(nth, OccurrenceScope.CLUSTER)),
                phase,
                new RuleAction.ReturnError(KafkaErrorCode.of(code)));
    }

    private ObservationProbe armAndWatch(ClusterSession session, FaultRule rule) {
        ArmedRule armed = session.faults().arm(rule);
        return ObservationProbe.subscribe(session, ReplayPosition.from(armed.replayCursor().getAsLong()));
    }

    private List<ScenarioEvent> settled(InitProducerIdTraffic traffic, ClusterSession session, ObservationProbe probe) {
        long boundary = traffic.lastRecordedSequence(session);
        assertThat(probe.awaitSequence(boundary, observationTimeout()))
                .as("the trace is delivered up to the last event of the traffic (%d); subscription error: %s; delivered so far: %d events",
                        boundary, probe.error(), probe.events().size())
                .isTrue();
        return probe.events();
    }

    private static String describe(List<ScenarioEvent> trace) {
        long asked = trace.stream()
                .filter(e -> e instanceof ScenarioEvent.RequestObserved r && r.api().equals(KnownKafkaIds.INIT_PRODUCER_ID))
                .count();
        long matched = trace.stream().filter(e -> e instanceof ScenarioEvent.RuleMatched).count();
        long applied = trace.stream().filter(e -> e instanceof ScenarioEvent.FaultApplied).count();
        return "the backend recorded %d InitProducerId requests, %d rule matches and %d applied faults".formatted(asked, matched, applied);
    }

    @Test
    default void everyAdvertisedErrorFailsTheFirstInitProducerIdAndTheRuleFiresOnce() {
        List<Integer> codes = initProducerIdCodes();
        Assumptions.assumeFalse(codes.isEmpty(), "no InitProducerId error is advertised");
        requireObservation();
        requireArming();
        InitProducerIdTraffic traffic = requireInitProducerIdTraffic();

        for (int code : codes) {
            String id = "fault.before-apply.error.api-22.code-" + code;
            FaultRule rule = failing("initpid-" + code, 1, code, RequestPhase.BEFORE_APPLY);
            assertThat(FaultCapabilities.required(rule).stream().map(CapabilityId::value))
                    .as("the rule built for %s must need that capability", id).contains(id);
            try (ClusterSession session = createBackend().start(sampleSpec())) {
                ObservationProbe probe = armAndWatch(session, rule);

                Initialized second = traffic.initialize(session);

                // The trace is read before the client's outcome is judged, so a failure of that outcome reports what the
                // backend did: whether the rule matched, whether it applied, and how often the client asked.
                List<ScenarioEvent> trace = settled(traffic, session, probe);
                String backendSaw = describe(trace);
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
                        .as("%s: the faulted request is a InitProducerId", id)
                        .anyMatch(e -> e instanceof ScenarioEvent.RequestObserved r
                                && r.requestId().equals(fault.requestId())
                                && r.api().equals(KnownKafkaIds.INIT_PRODUCER_ID));
                ObservationAsserts.assertOrderAndCausality(trace);

                if (INITPID_RETRIED.contains(code)) {
                    assertThat(second.ok()).as("%s: the client retries a retriable error by itself and is answered; %s", id, backendSaw).isTrue();
                } else {
                    assertThat(second.errorCode()).as("%s: what the client was told; %s", id, backendSaw).hasValue(code);
                }

                assertThat(traffic.initialize(session).ok()).as("%s: the rule fired once, so the next request is answered", id).isTrue();
            }
        }
    }

    @Test
    default void anInitProducerIdRuleWhoseOccurrenceIsNeverReachedIsNeverMatched() {
        List<Integer> codes = initProducerIdCodes();
        Assumptions.assumeFalse(codes.isEmpty(), "no InitProducerId error is advertised");
        requireObservation();
        requireArming();
        InitProducerIdTraffic traffic = requireInitProducerIdTraffic();
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = armAndWatch(session, failing("never", 1000, codes.get(0), RequestPhase.BEFORE_APPLY));

            assertThat(traffic.initialize(session).ok()).isTrue();
            // A backend retains a bounded number of events: keep the subscriber current between producers.
            settled(traffic, session, probe);
            assertThat(traffic.initialize(session).ok()).isTrue();

            assertThat(settled(traffic, session, probe))
                    .as("the 1000th request never came, so nothing is recorded as matched or applied")
                    .noneMatch(e -> e instanceof ScenarioEvent.RuleMatched || e instanceof ScenarioEvent.FaultApplied);
        }
    }

    @Test
    default void whatTheBackendCannotProveOnInitProducerIdIsRefusedNamingExactlyTheMissingIds() {
        requireArming();
        Set<CapabilityId> have = createBackend().capabilities().supported();
        Map<String, FaultRule> cells = Map.of(
                "an error answered after the request was applied",
                failing("after", 1, 51, RequestPhase.AFTER_APPLY_BEFORE_RESPONSE),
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
