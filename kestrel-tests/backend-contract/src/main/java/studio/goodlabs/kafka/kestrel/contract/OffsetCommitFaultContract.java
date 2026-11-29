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
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.ResponseErrors;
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
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * Proves the faults a backend advertises on OffsetCommit (API 8, #56): {@code fault.before-apply.error.api-8.code-N},
 * {@code fault.observe.api-8} and the predicate {@code fault.match.api-8.group}. For each advertised error code it
 * answers the question a scenario asks, with ordinary traffic from {@link OffsetCommitTraffic} and the evidence a
 * claim needs:
 *
 * <ul>
 *   <li>Given a rule that fails the 2nd OffsetCommit of group G with error E, when another group commits and G
 *       commits three times, then the other group is untouched, G's first commit is acknowledged, the second is
 *       told E (a retriable E is retried by the client, which is then acknowledged), and the rule fires once;
 *   <li>the failed commit was <em>not applied</em>: the committed offset read through a state witness (when the
 *       backend advertises one) is still the first commit's, never the failed one's;
 *   <li>the trace shows the rule armed, matched and applied at {@code BEFORE_APPLY}, in that causal order, and,
 *       when responses are recorded, the response of that very request reporting E for the partition;
 *   <li>a rule that selects a group nobody uses is never matched;
 *   <li>two overlapping rules: the earliest armed decides what the client is told and is the only one
 *       applied; the other is matched, visibly, and applies nothing (ADR-0015 section 8).
 * </ul>
 *
 * <p>A cell the backend does not advertise (an error answered after the commit was applied, a code no contract
 * proves) must be refused with {@link BackendError.CapabilityMissing} naming exactly the ids it lacks, never armed
 * and ignored. A backend advertising nothing for OffsetCommit is asked only that.
 */
public interface OffsetCommitFaultContract extends ObservationFixture {

    String GROUP = "contract-group";
    String OTHER_GROUP = "another-group";
    TopicPartition PARTITION = new TopicPartition("contract-topic", 0);
    CapabilityId COMMITTED = StateQuery.capabilityOf("committed-offsets");

    /** The errors a Kafka client retries by itself: the coordinator is loading, not available, or not the coordinator. */
    Set<Integer> CLIENT_RETRIED = Set.of(14, 15, 16);

    Pattern ERROR = Pattern.compile("fault\\.([a-z-]+)\\.error\\.api-8\\.code-(neg)?(\\d+)");
    Pattern MATCH = Pattern.compile("fault\\.match\\.api-8\\.[a-z-]+");

    default Optional<OffsetCommitTraffic> offsetCommitTraffic() {
        return Optional.empty();
    }

    /** Whether {@code capability} is a fault capability of OffsetCommit (API 8), proven by this contract. */
    static boolean isOffsetCommitId(CapabilityId capability) {
        String id = capability.value();
        return ERROR.matcher(id).matches()
                || MATCH.matcher(id).matches()
                || id.equals("fault.observe.api-8")
                || id.matches("fault\\.[a-z-]+\\.disconnect\\.api-8");
    }

    private OffsetCommitTraffic requireOffsetCommitTraffic() {
        return offsetCommitTraffic().orElseThrow(() -> new AssertionError("the backend advertises an OffsetCommit fault "
                + "but its test class supplies no OffsetCommitTraffic to prove it"));
    }

    private List<CapabilityId> advertisedOffsetCommitIds() {
        return createBackend().capabilities().supported().stream()
                .filter(OffsetCommitFaultContract::isOffsetCommitId)
                .sorted(Comparator.comparing(CapabilityId::value))
                .toList();
    }

    /** The error codes answered before the commit is applied that the backend advertises. */
    private List<Integer> beforeApplyCodes() {
        List<Integer> codes = new ArrayList<>();
        for (CapabilityId id : advertisedOffsetCommitIds()) {
            Matcher m = ERROR.matcher(id.value());
            if (m.matches() && m.group(1).equals("before-apply") && !RawErrorCodeContract.isRawErrorId(id)) {
                codes.add((m.group(2) == null ? 1 : -1) * Integer.parseInt(m.group(3)));
            }
        }
        return codes;
    }

    private static RequestSelector selector(String group, int nth) {
        return new RequestSelector(
                KnownKafkaIds.OFFSET_COMMIT,
                Optional.of(PARTITION.topic()),
                Optional.of(PARTITION.partition()),
                Optional.of(group),
                new Occurrence(nth, OccurrenceScope.CLUSTER));
    }

    private static FaultRule failing(String id, String group, int nth, int code) {
        return new FaultRule(
                new RuleId(id),
                selector(group, nth),
                RequestPhase.BEFORE_APPLY,
                new RuleAction.ReturnError(KafkaErrorCode.of(code)));
    }

    /** The offset {@code group} has committed for the partition according to a state witness; empty if the backend has none. */
    private Optional<Optional<Long>> committed(ClusterSession session, String group) {
        if (!createBackend().capabilities().supports(COMMITTED)
                || !createBackend().capabilities().supports(CoreCapabilities.STATE_INSPECTION)) {
            return Optional.empty();
        }
        StateAnswer answer = session.state()
                .snapshot(StateRequest.unordered(StateQuery.CommittedOffsets.allOf(group)))
                .answer();
        assertThat(answer).as("the backend has the committed offsets").isInstanceOf(StateAnswer.Present.class);
        Map<TopicPartition, Long> offsets =
                ((StateValue.CommittedOffsetsValue) ((StateAnswer.Present) answer).value()).offsets();
        return Optional.of(Optional.ofNullable(offsets.get(PARTITION)));
    }

    private ObservationProbe armAndWatch(ClusterSession session, FaultRule... rules) {
        long cursor = 0;
        for (FaultRule rule : rules) {
            ArmedRule armed = session.faults().arm(rule);
            cursor = cursor == 0 ? armed.replayCursor().getAsLong() : cursor;
        }
        return ObservationProbe.subscribe(session, ReplayPosition.from(cursor));
    }

    private List<ScenarioEvent> traceUpToNow(OffsetCommitTraffic traffic, ClusterSession session, ObservationProbe probe) {
        long boundary = traffic.lastRecordedSequence(session);
        assertThat(probe.awaitSequence(boundary, observationTimeout()))
                .as("the trace is delivered up to the last event of the traffic (%d); subscription error: %s; delivered so far: %d events",
                        boundary, probe.error(), probe.events().size())
                .isTrue();
        return probe.events();
    }

    /**
     * One commit, after which the probe is brought up to the last event it caused: a backend retains a bounded
     * number of events, so a subscriber that is not kept current between steps is the one that falls behind.
     */
    private OffsetCommitTraffic.CommitResult commitAndSettle(
            OffsetCommitTraffic traffic, ClusterSession session, ObservationProbe probe, String group, long offset) {
        OffsetCommitTraffic.CommitResult result = traffic.commit(session, group, offset);
        traceUpToNow(traffic, session, probe);
        return result;
    }

    @Test
    default void everyAdvertisedErrorFailsTheNthCommitOfItsGroupAndNeverAppliesIt() {
        List<Integer> codes = beforeApplyCodes();
        Assumptions.assumeFalse(codes.isEmpty(), "no OffsetCommit error is advertised");
        requireObservation();
        requireArming();
        OffsetCommitTraffic traffic = requireOffsetCommitTraffic();

        for (int code : codes) {
            String id = "fault.before-apply.error.api-8.code-" + code;
            FaultRule rule = failing("fail-" + code, GROUP, 2, code);
            assertThat(FaultCapabilities.required(rule).stream().map(CapabilityId::value))
                    .as("the rule built for %s must need that capability and the group predicate", id)
                    .contains(id, "fault.match.api-8.group");
            try (ClusterSession session = createBackend().start(sampleSpec())) {
                ObservationProbe probe = armAndWatch(session, rule);

                assertThat(commitAndSettle(traffic, session, probe, OTHER_GROUP, 100).acknowledged())
                        .as("%s: another group is untouched and is not counted", id).isTrue();
                assertThat(commitAndSettle(traffic, session, probe, GROUP, 5).acknowledged())
                        .as("%s: the first commit of the group is not the 2nd", id).isTrue();
                OffsetCommitTraffic.CommitResult second = commitAndSettle(traffic, session, probe, GROUP, 9);
                if (CLIENT_RETRIED.contains(code)) {
                    assertThat(second.acknowledged())
                            .as("%s: the client retries a retriable error by itself and the retry is acknowledged", id)
                            .isTrue();
                } else {
                    assertThat(second.errorCode()).as("%s: what the client was told", id).hasValue(code);
                    committed(session, GROUP).ifPresent(offset -> assertThat(offset)
                            .as("%s: the failed commit was not applied, so the offset is still the first commit's", id)
                            .hasValue(5L));
                }

                List<ScenarioEvent> trace = traceUpToNow(traffic, session, probe);
                List<ScenarioEvent.FaultApplied> applied = trace.stream()
                        .filter(e -> e instanceof ScenarioEvent.FaultApplied)
                        .map(e -> (ScenarioEvent.FaultApplied) e)
                        .toList();
                assertThat(applied).as("%s: the rule fires once", id).hasSize(1);
                ScenarioEvent.FaultApplied fault = applied.get(0);
                assertThat(fault.ruleId()).isEqualTo(rule.id());
                assertThat(fault.phase()).as("%s: it names its phase", id).isEqualTo(RequestPhase.BEFORE_APPLY);
                assertThat(trace)
                        .as("%s: the rule is matched once, on the request it was applied to", id)
                        .filteredOn(e -> e instanceof ScenarioEvent.RuleMatched)
                        .hasSize(1)
                        .allMatch(e -> ((ScenarioEvent.RuleMatched) e).requestId().equals(fault.requestId()));
                assertThat(trace)
                        .as("%s: the faulted request is an OffsetCommit", id)
                        .anyMatch(e -> e instanceof ScenarioEvent.RequestObserved r
                                && r.requestId().equals(fault.requestId())
                                && r.api().equals(KnownKafkaIds.OFFSET_COMMIT));
                if (createBackend().capabilities().supports(ObservationCapabilities.RESPONSE_WRITTEN)
                        && createBackend().capabilities().supports(ObservationCapabilities.RESPONSE_ERRORS)) {
                    ScenarioEvent.ResponseWritten response = trace.stream()
                            .filter(e -> e instanceof ScenarioEvent.ResponseWritten w
                                    && w.requestId().equals(fault.requestId()))
                            .map(e -> (ScenarioEvent.ResponseWritten) e)
                            .findFirst()
                            .orElseThrow(() -> new AssertionError(id + ": no response is recorded for the faulted commit"));
                    assertThat(response.errors().map(ResponseErrors::entities).orElse(List.of()))
                            .as("%s: the response written for that commit reports the error for the partition", id)
                            .anyMatch(e -> e.error().value() == code);
                }
                ObservationAsserts.assertCausalityOfWindow(session, trace);

                assertThat(commitAndSettle(traffic, session, probe, GROUP, 12).acknowledged())
                        .as("%s: the rule fires once, so the next commit is acknowledged", id).isTrue();
                committed(session, GROUP).ifPresent(offset -> assertThat(offset)
                        .as("%s: and applied", id).hasValue(12L));
                committed(session, OTHER_GROUP).ifPresent(offset -> assertThat(offset)
                        .as("%s: the other group's commit was never touched", id).hasValue(100L));
            }
        }
    }

    /** The error codes answered after the commit was applied that the backend advertises. */
    private List<Integer> afterApplyCodes() {
        List<Integer> codes = new ArrayList<>();
        for (CapabilityId id : advertisedOffsetCommitIds()) {
            Matcher m = ERROR.matcher(id.value());
            if (m.matches() && m.group(1).equals("after-apply-before-response")) {
                codes.add((m.group(2) == null ? 1 : -1) * Integer.parseInt(m.group(3)));
            }
        }
        return codes;
    }

    /**
     * Given a rule that answers the 2nd commit of a group with error E after it was applied, when the group commits
     * twice, then the fault is recorded at the after-apply phase on an OffsetCommit, the response written for that
     * very request reports E, and the committed offset is the one that commit carried (read through a state witness)
     * once the client is done: an answer that differs from the effect, never an effect that was not applied. A
     * client retries a retriable E, so the later request carries the same offset and is acknowledged.
     */
    @Test
    default void everyAdvertisedAfterApplyErrorAppliesTheCommitAndOnlyChangesTheAnswer() {
        List<Integer> codes = afterApplyCodes();
        Assumptions.assumeFalse(codes.isEmpty(), "no OffsetCommit error answered after apply is advertised");
        requireObservation();
        requireArming();
        OffsetCommitTraffic traffic = requireOffsetCommitTraffic();

        for (int code : codes) {
            String id = "fault.after-apply-before-response.error.api-8.code-" + code;
            FaultRule rule = new FaultRule(
                    new RuleId("late-" + code),
                    selector(GROUP, 2),
                    RequestPhase.AFTER_APPLY_BEFORE_RESPONSE,
                    new RuleAction.ReturnError(KafkaErrorCode.of(code)));
            try (ClusterSession session = createBackend().start(sampleSpec())) {
                ObservationProbe probe = armAndWatch(session, rule);

                assertThat(commitAndSettle(traffic, session, probe, GROUP, 5).acknowledged())
                        .as("%s: the first commit of the group is not the 2nd", id).isTrue();
                OffsetCommitTraffic.CommitResult second = commitAndSettle(traffic, session, probe, GROUP, 9);
                if (!CLIENT_RETRIED.contains(code) && code != 7) {
                    assertThat(second.errorCode()).as("%s: what the client was told", id).hasValue(code);
                }

                List<ScenarioEvent> trace = traceUpToNow(traffic, session, probe);
                ScenarioEvent.FaultApplied fault = trace.stream()
                        .filter(e -> e instanceof ScenarioEvent.FaultApplied)
                        .map(e -> (ScenarioEvent.FaultApplied) e)
                        .findFirst()
                        .orElseThrow(() -> new AssertionError(id + ": no FaultApplied was recorded"));
                assertThat(fault.ruleId()).isEqualTo(rule.id());
                assertThat(fault.phase()).as("%s: it names its phase", id).isEqualTo(RequestPhase.AFTER_APPLY_BEFORE_RESPONSE);
                assertThat(trace)
                        .as("%s: the faulted request is an OffsetCommit", id)
                        .anyMatch(e -> e instanceof ScenarioEvent.RequestObserved r
                                && r.requestId().equals(fault.requestId())
                                && r.api().equals(KnownKafkaIds.OFFSET_COMMIT));
                if (createBackend().capabilities().supports(ObservationCapabilities.RESPONSE_WRITTEN)) {
                    ScenarioEvent.ResponseWritten response = trace.stream()
                            .filter(e -> e instanceof ScenarioEvent.ResponseWritten w
                                    && w.requestId().equals(fault.requestId()))
                            .map(e -> (ScenarioEvent.ResponseWritten) e)
                            .findFirst()
                            .orElseThrow(() -> new AssertionError(id + ": an answer is written, not lost"));
                    assertThat(response.error())
                            .as("%s: the response recorded for that commit reports the substituted code", id)
                            .hasValueSatisfying(e -> assertThat((int) e.value()).isEqualTo(code));
                }
                ObservationAsserts.assertCausalityOfWindow(session, trace);
                committed(session, GROUP).ifPresent(offset -> assertThat(offset)
                        .as("%s: the commit was applied, so the committed offset is the one it carried", id)
                        .hasValue(9L));
            }
        }
    }

    @Test
    default void aRuleForAGroupNobodyUsesIsNeverMatched() {
        List<Integer> codes = beforeApplyCodes();
        Assumptions.assumeFalse(codes.isEmpty(), "no OffsetCommit error is advertised");
        requireObservation();
        requireArming();
        OffsetCommitTraffic traffic = requireOffsetCommitTraffic();
        FaultRule rule = failing("nobody", "a-group-that-never-commits", 1, codes.get(0));
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = armAndWatch(session, rule);

            assertThat(commitAndSettle(traffic, session, probe, GROUP, 3).acknowledged()).isTrue();
            assertThat(commitAndSettle(traffic, session, probe, GROUP, 4).acknowledged()).isTrue();

            List<ScenarioEvent> trace = traceUpToNow(traffic, session, probe);
            assertThat(trace)
                    .as("the rule never matched, so nothing is recorded as matched or applied")
                    .noneMatch(e -> e instanceof ScenarioEvent.RuleMatched || e instanceof ScenarioEvent.FaultApplied);
            committed(session, GROUP).ifPresent(offset -> assertThat(offset).hasValue(4L));
        }
    }

    @Test
    default void ofTwoOverlappingRulesTheEarliestArmedDecidesAndTheOtherIsOnlyMatched() {
        List<Integer> terminal = beforeApplyCodes().stream().filter(c -> !CLIENT_RETRIED.contains(c)).toList();
        Assumptions.assumeTrue(
                terminal.size() >= 2, "fewer than two OffsetCommit errors a client surfaces are advertised");
        requireObservation();
        requireArming();
        OffsetCommitTraffic traffic = requireOffsetCommitTraffic();
        FaultRule earlier = failing("earlier", GROUP, 1, terminal.get(0));
        FaultRule later = failing("later", GROUP, 1, terminal.get(1));
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = armAndWatch(session, earlier, later);

            OffsetCommitTraffic.CommitResult first = commitAndSettle(traffic, session, probe, GROUP, 7);

            assertThat(first.errorCode())
                    .as("the earliest armed rule decides what the client is told, not the one with the other error")
                    .hasValue(terminal.get(0));
            List<ScenarioEvent> trace = traceUpToNow(traffic, session, probe);
            assertThat(trace.stream()
                            .filter(e -> e instanceof ScenarioEvent.FaultApplied)
                            .map(e -> ((ScenarioEvent.FaultApplied) e).ruleId()))
                    .as("only the earliest armed rule is applied")
                    .containsExactly(earlier.id());
            assertThat(trace.stream()
                            .filter(e -> e instanceof ScenarioEvent.RuleMatched)
                            .map(e -> ((ScenarioEvent.RuleMatched) e).ruleId()))
                    .as("both rules matched, and the one that applied nothing is visible, never silent")
                    .containsExactlyInAnyOrder(earlier.id(), later.id());
            ObservationAsserts.assertCausalityOfWindow(session, trace);
            committed(session, GROUP).ifPresent(offset ->
                    assertThat(offset).as("the failed commit was not applied").isEmpty());
            assertThat(commitAndSettle(traffic, session, probe, GROUP, 7).acknowledged())
                    .as("both rules fired once, so the next commit is acknowledged").isTrue();
        }
    }

    @Test
    default void whatTheBackendCannotProveIsRefusedNamingExactlyTheMissingIds() {
        requireArming();
        Set<CapabilityId> have = createBackend().capabilities().supported();
        Map<String, FaultRule> cells = Map.of(
                "an error answered after the commit was applied",
                new FaultRule(
                        new RuleId("after"),
                        selector(GROUP, 1),
                        RequestPhase.AFTER_APPLY_BEFORE_RESPONSE,
                        new RuleAction.ReturnError(KafkaErrorCode.of(30))),
                "an error code no contract proves",
                failing("unproven", GROUP, 1, 4242));
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            cells.forEach((what, rule) -> {
                Set<CapabilityId> missing = new HashSet<>(FaultCapabilities.required(rule));
                missing.removeAll(have);
                if (missing.isEmpty()) {
                    return; // advertised, so proven by the other tests rather than refused
                }
                assertThatThrownBy(() -> session.faults().arm(rule))
                        .as("%s is refused, never armed and ignored", what)
                        .isInstanceOfSatisfying(BackendError.CapabilityMissing.class, e ->
                                assertThat(e.missing()).as("it names exactly what the backend lacks").isEqualTo(missing));
            });
        }
    }
}
