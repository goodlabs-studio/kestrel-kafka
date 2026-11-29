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
 * Proves the faults a backend advertises on FindCoordinator (API 10, D4-01):
 * {@code fault.before-apply.error.api-10.code-N} and the predicate {@code fault.match.api-10.group}. With
 * ordinary traffic from {@link CoordinatorDiscoveryTraffic}:
 *
 * <ul>
 *   <li>Given a rule that fails the 2nd discovery of group G with error E, when another group and then G
 *       look up their coordinator, then the other group is untouched, G's first lookup succeeds, the second is
 *       told E (a retriable E is retried by the client, which then learns the coordinator), and the rule fires
 *       once;
 *   <li>the trace shows the rule armed, matched and applied at {@code BEFORE_APPLY} on a FindCoordinator
 *       request, in causal order, and nothing else is matched or applied;
 *   <li>a rule that selects a group nobody uses is never matched.
 * </ul>
 *
 * <p>A cell the backend does not advertise (an answer after the request was applied, a code no contract proves)
 * is refused with {@link BackendError.CapabilityMissing} naming exactly the ids it lacks, never armed and
 * ignored.
 */
public interface CoordinatorDiscoveryFaultContract extends ObservationFixture {

    String DISCOVERY_GROUP = "discovery-group";
    String DISCOVERY_OTHER_GROUP = "discovery-other";

    /** The errors a Kafka client retries by itself when it looks up a coordinator: loading, or not available. */
    Set<Integer> DISCOVERY_RETRIED = Set.of(14, 15);

    Pattern DISCOVERY_ERROR = Pattern.compile("fault\\.([a-z-]+)\\.error\\.api-10\\.code-(neg)?(\\d+)");
    Pattern DISCOVERY_MATCH = Pattern.compile("fault\\.match\\.api-10\\.[a-z-]+");

    /**
     * How a backend's test class makes the backend handle coordinator discovery: for a real backend an
     * unmodified Kafka client asking who coordinates a group.
     */
    interface CoordinatorDiscoveryTraffic {

        /** The sequence of the last event recorded for {@code session}, read after a stimulus has returned. */
        long lastRecordedSequence(ClusterSession session);

        /**
         * One lookup of the coordinator of {@code group} by a client that stays connected between calls, so the
         * trace of a lookup is the FindCoordinator requests it caused. A client retries a retriable error itself,
         * so for such an error the result is the answer of the retry.
         */
        Discovery discover(ClusterSession session, String group);
    }

    /** What a lookup looked like from the client: the coordinator it learned, or the Kafka error it was told. */
    record Discovery(OptionalInt coordinator, OptionalInt errorCode) {
        public static Discovery found(int coordinator) {
            return new Discovery(OptionalInt.of(coordinator), OptionalInt.empty());
        }

        public static Discovery error(int code) {
            return new Discovery(OptionalInt.empty(), OptionalInt.of(code));
        }
    }

    default Optional<CoordinatorDiscoveryTraffic> coordinatorDiscoveryTraffic() {
        return Optional.empty();
    }

    /** Whether {@code capability} is a fault capability of FindCoordinator (API 10), proven by this contract. */
    static boolean isFindCoordinatorId(CapabilityId capability) {
        String id = capability.value();
        return DISCOVERY_ERROR.matcher(id).matches() || DISCOVERY_MATCH.matcher(id).matches();
    }

    private CoordinatorDiscoveryTraffic requireDiscoveryTraffic() {
        return coordinatorDiscoveryTraffic().orElseThrow(() -> new AssertionError(
                "the backend advertises a FindCoordinator fault but its test class supplies no "
                        + "CoordinatorDiscoveryTraffic to prove it"));
    }

    private List<Integer> beforeApplyCodes() {
        List<Integer> codes = new ArrayList<>();
        createBackend().capabilities().supported().stream()
                .map(CapabilityId::value)
                .sorted(Comparator.naturalOrder())
                .forEach(id -> {
                    Matcher m = DISCOVERY_ERROR.matcher(id);
                    if (m.matches() && m.group(1).equals("before-apply")) {
                        codes.add((m.group(2) == null ? 1 : -1) * Integer.parseInt(m.group(3)));
                    }
                });
        return codes;
    }

    private static RequestSelector selector(String group, int nth) {
        return RequestSelector.ofGroup(KnownKafkaIds.FIND_COORDINATOR, group, new Occurrence(nth, OccurrenceScope.CLUSTER));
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

    private List<ScenarioEvent> trace(CoordinatorDiscoveryTraffic traffic, ClusterSession session, ObservationProbe probe) {
        long boundary = traffic.lastRecordedSequence(session);
        assertThat(probe.awaitSequence(boundary, observationTimeout()))
                .as("the trace is delivered up to the last event of the traffic (%d); subscription error: %s; delivered so far: %d events",
                        boundary, probe.error(), probe.events().size())
                .isTrue();
        return probe.events();
    }

    @Test
    default void everyAdvertisedErrorFailsTheNthDiscoveryOfItsGroup() {
        List<Integer> codes = beforeApplyCodes();
        Assumptions.assumeFalse(codes.isEmpty(), "no FindCoordinator error is advertised");
        requireObservation();
        requireArming();
        CoordinatorDiscoveryTraffic traffic = requireDiscoveryTraffic();

        for (int code : codes) {
            String id = "fault.before-apply.error.api-10.code-" + code;
            FaultRule rule = failing("discover-" + code, DISCOVERY_GROUP, 2, code);
            assertThat(FaultCapabilities.required(rule).stream().map(CapabilityId::value))
                    .as("the rule built for %s must need that capability and the group predicate", id)
                    .contains(id, "fault.match.api-10.group");
            try (ClusterSession session = createBackend().start(sampleSpec())) {
                ObservationProbe probe = armAndWatch(session, rule);

                assertThat(traffic.discover(session, DISCOVERY_OTHER_GROUP).coordinator())
                        .as("%s: another group is untouched and is not counted", id).isPresent();
                assertThat(traffic.discover(session, DISCOVERY_GROUP).coordinator())
                        .as("%s: the first discovery of the group is not the 2nd", id).isPresent();
                Discovery second = traffic.discover(session, DISCOVERY_GROUP);
                if (DISCOVERY_RETRIED.contains(code)) {
                    assertThat(second.coordinator())
                            .as("%s: the client retries a retriable error by itself and learns the coordinator", id)
                            .isPresent();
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
                        .as("%s: the faulted request is a FindCoordinator", id)
                        .anyMatch(e -> e instanceof ScenarioEvent.RequestObserved r
                                && r.requestId().equals(fault.requestId())
                                && r.api().equals(KnownKafkaIds.FIND_COORDINATOR));
                ObservationAsserts.assertCausalityOfWindow(session, trace);

                assertThat(traffic.discover(session, DISCOVERY_GROUP).coordinator())
                        .as("%s: the rule fires once, so the next discovery succeeds", id).isPresent();
            }
        }
    }

    @Test
    default void aDiscoveryRuleForAGroupNobodyLooksUpIsNeverMatched() {
        List<Integer> codes = beforeApplyCodes();
        Assumptions.assumeFalse(codes.isEmpty(), "no FindCoordinator error is advertised");
        requireObservation();
        requireArming();
        CoordinatorDiscoveryTraffic traffic = requireDiscoveryTraffic();
        FaultRule rule = failing("nobody", "a-group-nobody-looks-up", 1, codes.get(0));
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = armAndWatch(session, rule);

            assertThat(traffic.discover(session, DISCOVERY_GROUP).coordinator()).isPresent();
            assertThat(traffic.discover(session, DISCOVERY_GROUP).coordinator()).isPresent();

            assertThat(trace(traffic, session, probe))
                    .as("the rule never matched, so nothing is recorded as matched or applied")
                    .noneMatch(e -> e instanceof ScenarioEvent.RuleMatched || e instanceof ScenarioEvent.FaultApplied);
        }
    }

    @Test
    default void whatTheBackendCannotProveOnFindCoordinatorIsRefusedNamingExactlyTheMissingIds() {
        requireArming();
        Set<CapabilityId> have = createBackend().capabilities().supported();
        Map<String, FaultRule> cells = Map.of(
                "an error answered after the lookup was applied",
                new FaultRule(new RuleId("after"), selector(DISCOVERY_GROUP, 1), RequestPhase.AFTER_APPLY_BEFORE_RESPONSE,
                        new RuleAction.ReturnError(KafkaErrorCode.of(15))),
                "an error code no contract proves",
                failing("unproven", DISCOVERY_GROUP, 1, 4242));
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
