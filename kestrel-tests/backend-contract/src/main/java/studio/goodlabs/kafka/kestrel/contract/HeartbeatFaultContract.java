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
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * Proves the faults a backend advertises on Heartbeat (API 12, D4-07): {@code fault.before-apply.error.api-12.code-N}
 * and {@code fault.match.api-12.group}. Each error a heartbeat can carry tells a classic group member that it must
 * rejoin, so the recovery is observable in two independent places, and the contract reads both:
 *
 * <ul>
 *   <li>the member (an unmodified Kafka consumer in {@link HeartbeatTraffic}) is assigned its partitions again;
 *   <li>the group state witness ({@code state.read.group-state}) shows a later generation than before the fault.
 * </ul>
 *
 * <p>Given a rule that fails the first heartbeat of group G with error E, when G has one member, then the rule
 * fires once on a Heartbeat request, the member recovers as above, the other group's member is not disturbed (no
 * second assignment), and the trace shows armed, matched and applied at {@code BEFORE_APPLY} in causal order. A
 * backend that advertises the fault without the group state witness is asked only for the member's side.
 */
public interface HeartbeatFaultContract extends ObservationFixture {

    KafkaApiKey HEARTBEAT_API = KafkaApiKey.of(12);
    String HEARTBEAT_GROUP = "heartbeat-group";
    String HEARTBEAT_OTHER_GROUP = "heartbeat-other";
    Duration HEARTBEAT_RECOVERY_BOUND = Duration.ofSeconds(60);

    Pattern HEARTBEAT_ERROR = Pattern.compile("fault\\.([a-z-]+)\\.error\\.api-12\\.code-(neg)?(\\d+)");
    Pattern HEARTBEAT_MATCH = Pattern.compile("fault\\.match\\.api-12\\.[a-z-]+");
    Pattern HEARTBEAT_OBSERVE = Pattern.compile("fault\\.observe\\.api-12");

    /** A group member whose assignments are counted, so a rejoin is visible without a sleep. */
    interface RebalancingMember extends AutoCloseable {
        /** Waits, event-driven, until the member has been assigned its partitions at least {@code times} times. */
        boolean awaitAssignments(int times, Duration bound);

        int assignments();

        @Override
        void close();
    }

    /** How a backend's test class makes a group member heartbeat: an unmodified Kafka consumer polling in the background. */
    interface HeartbeatTraffic {

        long lastRecordedSequence(ClusterSession session);

        /** Joins {@code group} with {@code contract-topic}, heartbeating quickly, and returns once it is first assigned. */
        RebalancingMember join(ClusterSession session, String group);
    }

    default Optional<HeartbeatTraffic> heartbeatTraffic() {
        return Optional.empty();
    }

    static boolean isHeartbeatId(CapabilityId capability) {
        String id = capability.value();
        return HEARTBEAT_ERROR.matcher(id).matches()
                || HEARTBEAT_MATCH.matcher(id).matches()
                || HEARTBEAT_OBSERVE.matcher(id).matches();
    }

    private HeartbeatTraffic requireHeartbeatTraffic() {
        return heartbeatTraffic().orElseThrow(() -> new AssertionError(
                "the backend advertises a Heartbeat fault but its test class supplies no HeartbeatTraffic to prove it"));
    }

    private List<Integer> heartbeatCodes() {
        List<Integer> codes = new ArrayList<>();
        createBackend().capabilities().supported().stream()
                .map(CapabilityId::value)
                .sorted(Comparator.naturalOrder())
                .forEach(id -> {
                    Matcher m = HEARTBEAT_ERROR.matcher(id);
                    if (m.matches() && m.group(1).equals("before-apply")) {
                        codes.add((m.group(2) == null ? 1 : -1) * Integer.parseInt(m.group(3)));
                    }
                });
        return codes;
    }

    private static FaultRule failing(String id, String group, int code, RequestPhase phase) {
        return new FaultRule(
                new RuleId(id),
                RequestSelector.ofGroup(HEARTBEAT_API, group, new Occurrence(1, OccurrenceScope.CLUSTER)),
                phase,
                new RuleAction.ReturnError(KafkaErrorCode.of(code)));
    }

    /** The generation of {@code group} according to the group state witness, if the backend advertises one. */
    private Optional<Long> generation(ClusterSession session, String group) {
        if (!createBackend().capabilities().supports(StateQuery.capabilityOf("group-state"))) {
            return Optional.empty();
        }
        StateAnswer answer = session.state()
                .snapshot(new StateRequest(new StateQuery.GroupState(group), ConsistencyGuarantee.AT_LEAST_FRONTIER))
                .answer();
        assertThat(answer).isInstanceOf(StateAnswer.Present.class);
        return Optional.of(((StateValue.GroupStateValue) ((StateAnswer.Present) answer).value()).epoch());
    }

    @Test
    default void everyAdvertisedErrorFailsTheFirstHeartbeatOfItsGroupAndTheMemberRejoins() {
        List<Integer> codes = heartbeatCodes();
        Assumptions.assumeFalse(codes.isEmpty(), "no Heartbeat error is advertised");
        requireObservation();
        requireArming();
        HeartbeatTraffic traffic = requireHeartbeatTraffic();

        for (int code : codes) {
            String id = "fault.before-apply.error.api-12.code-" + code;
            FaultRule rule = failing("heartbeat-" + code, HEARTBEAT_GROUP, code, RequestPhase.BEFORE_APPLY);
            assertThat(FaultCapabilities.required(rule).stream().map(CapabilityId::value))
                    .as("the rule built for %s must need that capability and the group predicate", id)
                    .contains(id, "fault.match.api-12.group");
            try (ClusterSession session = createBackend().start(sampleSpec());
                    RebalancingMember bystander = traffic.join(session, HEARTBEAT_OTHER_GROUP);
                    RebalancingMember member = traffic.join(session, HEARTBEAT_GROUP)) {
                Optional<Long> before = generation(session, HEARTBEAT_GROUP);
                assertThat(member.assignments()).as("%s: assigned once before the fault", id).isEqualTo(1);

                ArmedRule armed = session.faults().arm(rule);
                ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.from(armed.replayCursor().getAsLong()));

                assertThat(member.awaitAssignments(2, HEARTBEAT_RECOVERY_BOUND))
                        .as("%s: the member rejoined and was assigned its partitions again", id).isTrue();
                before.ifPresent(generation -> assertThat(generation(session, HEARTBEAT_GROUP).orElseThrow())
                        .as("%s: the group's generation moved on", id).isGreaterThan(generation));
                assertThat(bystander.assignments()).as("%s: the other group's member was not disturbed", id).isEqualTo(1);

                long boundary = traffic.lastRecordedSequence(session);
                assertThat(probe.awaitSequence(boundary, observationTimeout())).isTrue();
                List<ScenarioEvent> trace = probe.events();
                List<ScenarioEvent.FaultApplied> applied = trace.stream()
                        .filter(e -> e instanceof ScenarioEvent.FaultApplied)
                        .map(e -> (ScenarioEvent.FaultApplied) e)
                        .toList();
                assertThat(applied).as("%s: the rule fires once", id).hasSize(1);
                assertThat(applied.get(0).ruleId()).isEqualTo(rule.id());
                assertThat(applied.get(0).phase()).isEqualTo(RequestPhase.BEFORE_APPLY);
                assertThat(trace)
                        .as("%s: the faulted request is a Heartbeat", id)
                        .anyMatch(e -> e instanceof ScenarioEvent.RequestObserved r
                                && r.requestId().equals(applied.get(0).requestId())
                                && r.api().equals(HEARTBEAT_API));
                // Background heartbeats mean a response written after arming can name a request observed before the
                // subscription window, so the whole-trace causality helper does not apply; the fault's own chain does.
                List<ScenarioEvent.RuleMatched> matched = trace.stream()
                        .filter(e -> e instanceof ScenarioEvent.RuleMatched)
                        .map(e -> (ScenarioEvent.RuleMatched) e)
                        .toList();
                assertThat(matched).as("%s: matched once", id).hasSize(1);
                assertThat(matched.get(0).requestId()).as("%s: on the request it was applied to", id)
                        .isEqualTo(applied.get(0).requestId());
                ScenarioEvent.RuleArmed ruleArmed = trace.stream()
                        .filter(e -> e instanceof ScenarioEvent.RuleArmed)
                        .map(e -> (ScenarioEvent.RuleArmed) e)
                        .findFirst()
                        .orElseThrow(() -> new AssertionError(id + ": no RuleArmed in the trace"));
                assertThat(ruleArmed.sequence()).as("%s: armed, then matched, then applied", id)
                        .isLessThan(matched.get(0).sequence());
                assertThat(matched.get(0).sequence()).isLessThan(applied.get(0).sequence());
            }
        }
    }

    @Test
    default void aHeartbeatOfOneGroupIsObservedWithoutDisturbingAnyMember() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(new CapabilityId("fault.observe.api-12")),
                "Heartbeat observation is not advertised");
        requireObservation();
        requireArming();
        HeartbeatTraffic traffic = requireHeartbeatTraffic();
        FaultRule rule = new FaultRule(
                new RuleId("heartbeat-observe"),
                RequestSelector.ofGroup(HEARTBEAT_API, HEARTBEAT_GROUP, new Occurrence(1, OccurrenceScope.CLUSTER)),
                RequestPhase.BEFORE_APPLY,
                new RuleAction.Observe());
        assertThat(FaultCapabilities.required(rule).stream().map(CapabilityId::value))
                .as("the rule must need the observation capability and the group predicate")
                .contains("fault.observe.api-12", "fault.match.api-12.group");
        try (ClusterSession session = createBackend().start(sampleSpec());
                RebalancingMember bystander = traffic.join(session, HEARTBEAT_OTHER_GROUP);
                RebalancingMember member = traffic.join(session, HEARTBEAT_GROUP)) {
            ArmedRule armed = session.faults().arm(rule);
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.from(armed.replayCursor().getAsLong()));

            // Event-driven: the match is the evidence that a heartbeat of the group arrived, so nothing sleeps for it.
            ScenarioEvent.RuleMatched matched = probe.awaitFirst(
                            ScenarioEvent.RuleMatched.class, m -> m.ruleId().equals(rule.id()), HEARTBEAT_RECOVERY_BOUND)
                    .orElseThrow(() -> new AssertionError("the heartbeat of the group was never matched"));
            long boundary = traffic.lastRecordedSequence(session);
            assertThat(probe.awaitSequence(boundary, observationTimeout())).isTrue();
            List<ScenarioEvent> trace = probe.events();
            assertThat(trace)
                    .as("the matched request is a Heartbeat, and the rule applied nothing")
                    .anyMatch(e -> e instanceof ScenarioEvent.RequestObserved r
                            && r.requestId().equals(matched.requestId())
                            && r.api().equals(HEARTBEAT_API))
                    .noneMatch(e -> e instanceof ScenarioEvent.FaultApplied);
            assertThat(trace.stream().filter(e -> e instanceof ScenarioEvent.RuleMatched).count())
                    .as("the rule matches once").isEqualTo(1);
            assertThat(member.assignments()).as("observing disturbs no member").isEqualTo(1);
            assertThat(bystander.assignments()).as("nor the other group's member").isEqualTo(1);
        }
    }

    @Test
    default void whatTheBackendCannotProveOnHeartbeatIsRefusedNamingExactlyTheMissingIds() {
        requireArming();
        Set<CapabilityId> have = createBackend().capabilities().supported();
        Map<String, FaultRule> cells = Map.of(
                "an error answered after the heartbeat was applied",
                failing("after", HEARTBEAT_GROUP, 27, RequestPhase.AFTER_APPLY_BEFORE_RESPONSE),
                "an error code no contract proves",
                failing("unproven", HEARTBEAT_GROUP, 4242, RequestPhase.BEFORE_APPLY));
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
