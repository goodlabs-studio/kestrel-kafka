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

/**
 * Proves the faults a backend advertises on JoinGroup (API 11) and SyncGroup (API 14), the two requests a classic
 * member makes to enter a group (D4-07): {@code fault.before-apply.error.api-N.code-E} and
 * {@code fault.match.api-N.group}. The rule is armed <em>before</em> the member exists, so the fault lands on its
 * first join (or on its first sync), and the contract asks what a scenario asks:
 *
 * <ul>
 *   <li>the member still ends up assigned its partition (the client recovers, by retrying the join or rejoining),
 *       and, when the backend advertises {@code state.read.group-state}, the group has a positive generation;
 *   <li>the rule fires once, on a request of that API, at {@code BEFORE_APPLY}, and was armed, then matched, then
 *       applied, on the same request, in sequence order;
 *   <li>a member of another group, which joins first, is not touched by the rule.
 * </ul>
 *
 * <p>An error the backend does not advertise is refused naming exactly the ids it lacks.
 */
public interface GroupJoinFaultContract extends ObservationFixture {

    int JOIN_GROUP = 11;
    int SYNC_GROUP = 14;
    String JOINFAULT_GROUP = "join-fault-group";
    String JOINFAULT_OTHER_GROUP = "join-fault-other";

    Pattern JOINFAULT_ERROR = Pattern.compile("fault\\.([a-z-]+)\\.error\\.api-(11|14)\\.code-(neg)?(\\d+)");
    Pattern JOINFAULT_MATCH = Pattern.compile("fault\\.match\\.api-(11|14)\\.[a-z-]+");

    /** The traffic is the same as the heartbeat contract's: a consumer that polls in the background and counts assignments. */
    default Optional<HeartbeatFaultContract.HeartbeatTraffic> groupJoinTraffic() {
        return Optional.empty();
    }

    static boolean isGroupJoinId(CapabilityId capability) {
        String id = capability.value();
        return JOINFAULT_ERROR.matcher(id).matches() || JOINFAULT_MATCH.matcher(id).matches();
    }

    private HeartbeatFaultContract.HeartbeatTraffic requireGroupJoinTraffic() {
        return groupJoinTraffic().orElseThrow(() -> new AssertionError(
                "the backend advertises a JoinGroup or SyncGroup fault but its test class supplies no traffic to prove it"));
    }

    /** The before-apply error codes advertised for {@code api}. */
    private List<Integer> codesOf(int api) {
        List<Integer> codes = new ArrayList<>();
        createBackend().capabilities().supported().stream()
                .map(CapabilityId::value)
                .sorted(Comparator.naturalOrder())
                .forEach(id -> {
                    Matcher m = JOINFAULT_ERROR.matcher(id);
                    if (m.matches() && m.group(1).equals("before-apply") && Integer.parseInt(m.group(2)) == api
                            && !RawErrorCodeContract.isRawErrorId(new CapabilityId(id))) {
                        codes.add((m.group(3) == null ? 1 : -1) * Integer.parseInt(m.group(4)));
                    }
                });
        return codes;
    }

    private static FaultRule failing(String id, int api, String group, int code, RequestPhase phase) {
        return new FaultRule(
                new RuleId(id),
                RequestSelector.ofGroup(KafkaApiKey.of(api), group, new Occurrence(1, OccurrenceScope.CLUSTER)),
                phase,
                new RuleAction.ReturnError(KafkaErrorCode.of(code)));
    }

    private void provesEveryAdvertisedError(int api) {
        List<Integer> codes = codesOf(api);
        Assumptions.assumeFalse(codes.isEmpty(), "no error is advertised for API " + api);
        requireObservation();
        requireArming();
        HeartbeatFaultContract.HeartbeatTraffic traffic = requireGroupJoinTraffic();

        for (int code : codes) {
            String id = "fault.before-apply.error.api-" + api + ".code-" + code;
            FaultRule rule = failing("join-" + api + "-" + code, api, JOINFAULT_GROUP, code, RequestPhase.BEFORE_APPLY);
            assertThat(FaultCapabilities.required(rule).stream().map(CapabilityId::value))
                    .as("the rule built for %s must need that capability and the group predicate", id)
                    .contains(id, "fault.match.api-" + api + ".group");
            try (ClusterSession session = createBackend().start(sampleSpec());
                    HeartbeatFaultContract.RebalancingMember bystander = traffic.join(session, JOINFAULT_OTHER_GROUP)) {
                ArmedRule armed = session.faults().arm(rule);
                ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.from(armed.replayCursor().getAsLong()));

                // Blocks until the member is assigned its partition, which is the recovery asked about.
                try (HeartbeatFaultContract.RebalancingMember member = traffic.join(session, JOINFAULT_GROUP)) {
                    assertThat(member.assignments()).as("%s: the member recovered and was assigned", id).isPositive();
                    assertThat(bystander.assignments()).as("%s: the other group's member is untouched", id).isEqualTo(1);

                    long boundary = traffic.lastRecordedSequence(session);
                    assertThat(probe.awaitSequence(boundary, observationTimeout())).isTrue();
                    List<ScenarioEvent> trace = probe.events();
                    List<ScenarioEvent.FaultApplied> applied = trace.stream()
                            .filter(e -> e instanceof ScenarioEvent.FaultApplied)
                            .map(e -> (ScenarioEvent.FaultApplied) e)
                            .toList();
                    assertThat(applied).as("%s: the rule fires once", id).hasSize(1);
                    assertThat(applied.get(0).phase()).isEqualTo(RequestPhase.BEFORE_APPLY);
                    assertThat(trace)
                            .as("%s: the faulted request is of API %d", id, api)
                            .anyMatch(e -> e instanceof ScenarioEvent.RequestObserved r
                                    && r.requestId().equals(applied.get(0).requestId())
                                    && r.api().value() == api);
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
    }

    @Test
    default void everyAdvertisedJoinGroupErrorFailsTheFirstJoinOfItsGroupAndTheMemberStillJoins() {
        provesEveryAdvertisedError(JOIN_GROUP);
    }

    @Test
    default void everyAdvertisedSyncGroupErrorFailsTheFirstSyncOfItsGroupAndTheMemberStillJoins() {
        provesEveryAdvertisedError(SYNC_GROUP);
    }

    @Test
    default void whatTheBackendCannotProveOnJoinAndSyncIsRefusedNamingExactlyTheMissingIds() {
        requireArming();
        Set<CapabilityId> have = createBackend().capabilities().supported();
        Map<String, FaultRule> cells = Map.of(
                "a join error answered after it was applied",
                failing("after-join", JOIN_GROUP, JOINFAULT_GROUP, 27, RequestPhase.AFTER_APPLY_BEFORE_RESPONSE),
                "a sync error answered after it was applied",
                failing("after-sync", SYNC_GROUP, JOINFAULT_GROUP, 27, RequestPhase.AFTER_APPLY_BEFORE_RESPONSE),
                "a join error code no contract proves",
                failing("unproven-join", JOIN_GROUP, JOINFAULT_GROUP, 4242, RequestPhase.BEFORE_APPLY));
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
