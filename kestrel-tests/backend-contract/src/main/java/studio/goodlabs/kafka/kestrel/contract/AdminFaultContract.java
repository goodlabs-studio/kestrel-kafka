// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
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
 * Proves the faults a backend advertises on the topic administration APIs (CreateTopics 19, DeleteTopics 20,
 * CreatePartitions 37): {@code fault.before-apply.error.api-N.code-M}. These requests name no partition, so a rule selects
 * the API and counts requests on the cluster. With an unmodified admin client from {@link AdminTraffic}:
 *
 * <ul>
 *   <li>Given a rule that answers the first request of the API with error E before it is applied, a retriable E
 *       ({@code NOT_CONTROLLER}) is retried by the client, which asks for the controller again and still completes the
 *       operation, so the cluster ends up as if the first request had never failed;
 *   <li>the rule fires once, on a request of that API, at {@code BEFORE_APPLY}, matched once on that same request, armed then
 *       matched then applied in sequence order;
 *   <li>the answer that was written reports the error for the topics the request named;
 *   <li>a rule whose occurrence is never reached is never matched.
 * </ul>
 *
 * <p>A cell the backend does not advertise is refused with {@link BackendError.CapabilityMissing} naming exactly the ids it
 * lacks.
 */
public interface AdminFaultContract extends ObservationFixture {

    String TOPIC = "contract-topic";
    Pattern ADMIN_ERROR = Pattern.compile("fault\\.before-apply\\.error\\.api-(19|20|37|72)\\.code-(\\d+)");
    /** The errors an admin client retries by itself: it asks for the controller again and repeats the request. */
    Set<Integer> ADMIN_RETRIED = Set.of(41, 89);
    /** PushTelemetry (KIP-714) is answered like an administration request but no client library is in the way: it is written by hand. */
    int PUSH_TELEMETRY = 72;

    /** What an admin client came to know of one operation: whether it completed, and the Kafka error it was told, if any. */
    record Outcome(boolean completed, OptionalInt errorCode) {
        public static Outcome done() {
            return new Outcome(true, OptionalInt.empty());
        }

        public static Outcome error(int code) {
            return new Outcome(false, OptionalInt.of(code));
        }
    }

    /** How a backend's test class makes the backend handle the administration APIs with an unmodified client. */
    interface AdminTraffic {

        long lastRecordedSequence(ClusterSession session);

        /**
         * One operation through an admin client: {@code 19} creates a topic that does not exist yet, {@code 20} deletes
         * {@code contract-topic}, {@code 37} grows {@code contract-topic} by one partition. It reports what the client was
         * told once the operation finished or the client gave up. {@code 72} pushes client telemetry, written by hand.
         */
        Outcome run(ClusterSession session, int api);

        /**
         * The error code the answer to one hand-written request of {@code api} carries for its topic, read off the wire, with no
         * client library in between to retry or interpret it. Empty when this traffic cannot write one. It is the evidence of what
         * the wire carried, apart from whether the cluster ends up as if the request had never failed.
         */
        default OptionalInt wireAnswer(ClusterSession session, int api) {
            return OptionalInt.empty();
        }
    }

    default Optional<AdminTraffic> adminTraffic() {
        return Optional.empty();
    }

    Pattern ADMIN_TOPIC_MATCH = Pattern.compile("fault\\.match\\.api-(19|20|37)\\.topic");

    /** The topic predicate of an administration rule: proven by {@code anAdministrationRuleThatNamesATopicIsMatchedOnlyByTheRequestsThatNameIt}. */
    static boolean isAdminTopicMatchId(CapabilityId capability) {
        return ADMIN_TOPIC_MATCH.matcher(capability.value()).matches();
    }

    static boolean isAdminId(CapabilityId capability) {
        return ADMIN_ERROR.matcher(capability.value()).matches();
    }

    private AdminTraffic requireAdminTraffic() {
        return adminTraffic().orElseThrow(() -> new AssertionError(
                "the backend advertises an administration fault but its test class supplies no AdminTraffic to prove it"));
    }

    private List<CapabilityId> adminCells() {
        return createBackend().capabilities().supported().stream()
                .filter(AdminFaultContract::isAdminId)
                .sorted(Comparator.comparing(CapabilityId::value))
                .toList();
    }

    /** PushTelemetry exists from Kafka 4.0 on (kfake's 3.7 brokers do not serve it), so a cluster for it presents that release. */
    private ClusterSpecification specFor(int api) {
        ClusterSpecification sample = sampleSpec();
        return api == PUSH_TELEMETRY
                ? new ClusterSpecification(sample.brokers(), sample.topics(), studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget.of(4, 0))
                : sample;
    }

    private static FaultRule failing(String id, int api, int nth, int code, RequestPhase phase) {
        return new FaultRule(
                new RuleId(id),
                new RequestSelector(new KafkaApiKey((short) api), Optional.empty(), Optional.empty(), Optional.empty(),
                        new Occurrence(nth, OccurrenceScope.CLUSTER)),
                phase,
                new RuleAction.ReturnError(KafkaErrorCode.of(code)));
    }

    private ObservationProbe armAndWatch(ClusterSession session, FaultRule rule) {
        ArmedRule armed = session.faults().arm(rule);
        return ObservationProbe.subscribe(session, ReplayPosition.from(armed.replayCursor().getAsLong()));
    }

    private List<ScenarioEvent> settled(AdminTraffic traffic, ClusterSession session, ObservationProbe probe) {
        long boundary = traffic.lastRecordedSequence(session);
        assertThat(probe.awaitSequence(boundary, observationTimeout()))
                .as("the trace is delivered up to the last event of the traffic (%d); subscription error: %s; delivered so far: %d events",
                        boundary, probe.error(), probe.events().size())
                .isTrue();
        return probe.events();
    }

    @Test
    default void everyAdvertisedErrorFailsTheFirstRequestOfTheApiAndTheRuleFiresOnce() {
        List<CapabilityId> cells = adminCells();
        Assumptions.assumeFalse(cells.isEmpty(), "no administration error is advertised");
        requireObservation();
        requireArming();
        AdminTraffic traffic = requireAdminTraffic();

        for (CapabilityId capability : cells) {
            Matcher cell = ADMIN_ERROR.matcher(capability.value());
            assertThat(cell.matches()).isTrue();
            int api = Integer.parseInt(cell.group(1));
            int code = Integer.parseInt(cell.group(2));
            String id = capability.value();
            FaultRule rule = failing("admin-" + api + "-" + code, api, 1, code, RequestPhase.BEFORE_APPLY);
            assertThat(FaultCapabilities.required(rule)).as("the rule built for %s must need that capability", id).contains(capability);
            try (ClusterSession session = createBackend().start(specFor(api))) {
                ObservationProbe probe = armAndWatch(session, rule);

                Outcome outcome = traffic.run(session, api);
                if (ADMIN_RETRIED.contains(code) && api != PUSH_TELEMETRY) {
                    assertThat(outcome.errorCode()).as("%s: the client retried and was not told", id).isEmpty();
                    assertThat(outcome.completed()).as("%s: and the operation completed", id).isTrue();
                } else {
                    assertThat(outcome.errorCode()).as("%s: what the client was told", id).hasValue(code);
                }

                List<ScenarioEvent> trace = settled(traffic, session, probe);
                List<ScenarioEvent.FaultApplied> applied = trace.stream()
                        .filter(e -> e instanceof ScenarioEvent.FaultApplied)
                        .map(e -> (ScenarioEvent.FaultApplied) e)
                        .toList();
                assertThat(applied).as("%s: the rule fires once", id).hasSize(1);
                assertThat(applied.get(0).phase()).isEqualTo(RequestPhase.BEFORE_APPLY);
                assertThat(trace)
                        .as("%s: the faulted request is of that API", id)
                        .anyMatch(e -> e instanceof ScenarioEvent.RequestObserved r
                                && r.requestId().equals(applied.get(0).requestId())
                                && r.api().equals(new KafkaApiKey((short) api)));
                List<ScenarioEvent.RuleMatched> matched = trace.stream()
                        .filter(e -> e instanceof ScenarioEvent.RuleMatched)
                        .map(e -> (ScenarioEvent.RuleMatched) e)
                        .toList();
                assertThat(matched).as("%s: matched once", id).hasSize(1);
                assertThat(matched.get(0).requestId()).isEqualTo(applied.get(0).requestId());
                ScenarioEvent.RuleArmed armed = trace.stream()
                        .filter(e -> e instanceof ScenarioEvent.RuleArmed)
                        .map(e -> (ScenarioEvent.RuleArmed) e)
                        .findFirst()
                        .orElseThrow(() -> new AssertionError(id + ": no RuleArmed in the trace"));
                assertThat(armed.sequence()).as("%s: armed, matched, applied, in order", id).isLessThan(matched.get(0).sequence());
                assertThat(matched.get(0).sequence()).isLessThan(applied.get(0).sequence());

                ScenarioEvent.ResponseWritten written = trace.stream()
                        .filter(e -> e instanceof ScenarioEvent.ResponseWritten w
                                && w.requestId().equals(applied.get(0).requestId()))
                        .map(e -> (ScenarioEvent.ResponseWritten) e)
                        .findFirst()
                        .orElseThrow(() -> new AssertionError(id + ": the answer to the faulted request was not recorded"));
                if (api != PUSH_TELEMETRY) {
                    assertThat(written.errors().flatMap(e -> e.completeEntities()).orElse(List.of()))
                            .as("%s: the answer reports the error for the topics the request named", id)
                            .anyMatch(e -> e.error().equals(KafkaErrorCode.of(code)));
                }
            }
        }
    }

    @Test
    default void theErrorTheRuleInjectsIsWhatTheWireCarriesWhateverBecomesOfTheOperation() {
        List<CapabilityId> cells = adminCells();
        Assumptions.assumeFalse(cells.isEmpty(), "no administration error is advertised");
        requireArming();
        AdminTraffic traffic = requireAdminTraffic();
        for (CapabilityId capability : cells) {
            Matcher cell = ADMIN_ERROR.matcher(capability.value());
            assertThat(cell.matches()).isTrue();
            int api = Integer.parseInt(cell.group(1));
            int code = Integer.parseInt(cell.group(2));
            try (ClusterSession session = createBackend().start(specFor(api))) {
                session.faults().arm(failing("wire-" + api + "-" + code, api, 1, code, RequestPhase.BEFORE_APPLY));

                OptionalInt first = traffic.wireAnswer(session, api);
                Assumptions.assumeTrue(first.isPresent(), "this traffic writes no request by hand");
                assertThat(first).as("%s: the very first answer on the wire, before any retry could have hidden it", capability.value())
                        .hasValue(code);
                assertThat(traffic.wireAnswer(session, api)).as("%s: the rule fired once, so the next request is the cluster's own", capability.value())
                        .isNotEqualTo(OptionalInt.of(code));
            }
        }
    }

    @Test
    default void anAdministrationRuleWhoseOccurrenceIsNeverReachedIsNeverMatched() {
        List<CapabilityId> cells = adminCells();
        Assumptions.assumeFalse(cells.isEmpty(), "no administration error is advertised");
        requireObservation();
        requireArming();
        AdminTraffic traffic = requireAdminTraffic();
        Matcher cell = ADMIN_ERROR.matcher(cells.get(0).value());
        assertThat(cell.matches()).isTrue();
        int api = Integer.parseInt(cell.group(1));
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = armAndWatch(session,
                    failing("never", api, 100000, Integer.parseInt(cell.group(2)), RequestPhase.BEFORE_APPLY));

            assertThat(traffic.run(session, api).completed()).isTrue();

            assertThat(settled(traffic, session, probe))
                    .as("the 100000th request never came, so nothing is recorded as matched or applied")
                    .noneMatch(e -> e instanceof ScenarioEvent.RuleMatched || e instanceof ScenarioEvent.FaultApplied);
        }
    }

    /**
     * Selecting an administration request by a topic ({@code fault.match.api-N.topic}, the generalisation of the Metadata predicate of
     * ADR-0005): the request is what is matched and counted, never the topic, so a rule that names a topic is not matched by a request
     * that names another one, is matched by the request that names it, and a partition (which these requests do not carry) is refused.
     */
    @Test
    default void anAdministrationRuleThatNamesATopicIsMatchedOnlyByTheRequestsThatNameIt() {
        Map<Integer, String> targets = Map.of(19, "admin-contract-topic", 20, TOPIC, 37, TOPIC);
        // Driven by the ADVERTISED selector cells, so none can escape: each one needs an administration error of its own API to be
        // exercised through, and a backend that advertises the selector without one fails here rather than being skipped.
        List<CapabilityId> selectors = createBackend().capabilities().supported().stream()
                .filter(AdminFaultContract::isAdminTopicMatchId)
                .sorted(Comparator.comparing(CapabilityId::value))
                .toList();
        Assumptions.assumeFalse(selectors.isEmpty(), "no administration topic selector is advertised");
        requireObservation();
        requireArming();
        AdminTraffic traffic = requireAdminTraffic();
        for (CapabilityId selector : selectors) {
            Matcher cell = ADMIN_TOPIC_MATCH.matcher(selector.value());
            assertThat(cell.matches()).isTrue();
            int api = Integer.parseInt(cell.group(1));
            List<Integer> codes = adminCells().stream()
                    .map(c -> ADMIN_ERROR.matcher(c.value()))
                    .filter(m -> m.matches() && Integer.parseInt(m.group(1)) == api)
                    .map(m -> Integer.parseInt(m.group(2)))
                    .sorted()
                    .toList();
            assertThat(codes)
                    .as("%s is advertised but no administration error of api %d is, so the selector cannot be exercised: advertise one"
                            + " or do not advertise the selector", selector, api)
                    .isNotEmpty();
            int code = codes.get(0);
            FaultRule other = topicRule("other-" + api, api, "a-topic-no-request-names", code);
            assertThat(FaultCapabilities.required(other)).extracting(CapabilityId::value).contains(selector.value());
            try (ClusterSession session = createBackend().start(specFor(api))) {
                ObservationProbe probe = armAndWatch(session, other);
                assertThat(traffic.run(session, api).completed()).as("api %d: a request that names another topic is not faulted", api).isTrue();
                assertThat(settled(traffic, session, probe))
                        .as("api %d: a request that names another topic is neither matched nor faulted", api)
                        .noneMatch(e -> e instanceof ScenarioEvent.RuleMatched || e instanceof ScenarioEvent.FaultApplied);
            }
            try (ClusterSession session = createBackend().start(specFor(api))) {
                ObservationProbe probe = armAndWatch(session, topicRule("named-" + api, api, targets.get(api), code));
                Outcome outcome = traffic.run(session, api);
                if (ADMIN_RETRIED.contains(code)) {
                    assertThat(outcome.completed()).as("api %d: the client retried the retriable error and the operation completed", api).isTrue();
                } else {
                    assertThat(outcome.errorCode()).as("api %d: the request that names the topic is faulted", api).hasValue(code);
                }
                List<ScenarioEvent> trace = settled(traffic, session, probe);
                assertThat(trace.stream().filter(e -> e instanceof ScenarioEvent.RuleMatched).count()).as("api %d: matched once", api).isEqualTo(1);
                assertThat(trace.stream().filter(e -> e instanceof ScenarioEvent.FaultApplied).count()).as("api %d: applied once", api).isEqualTo(1);
            }
            try (ClusterSession session = createBackend().start(specFor(api))) {
                FaultRule withPartition = new FaultRule(new RuleId("partition-" + api),
                        new RequestSelector(new KafkaApiKey((short) api), Optional.of(targets.get(api)), Optional.of(0), Optional.empty(),
                                new Occurrence(1, OccurrenceScope.CLUSTER)),
                        RequestPhase.BEFORE_APPLY, new RuleAction.ReturnError(KafkaErrorCode.of(code)));
                assertThatThrownBy(() -> session.faults().arm(withPartition))
                        .as("api %d: these requests name no partition, so a partition is refused, never ignored", api)
                        .isInstanceOf(BackendError.InvalidArgument.class);
            }
        }
    }

    private static FaultRule topicRule(String id, int api, String topic, int code) {
        return new FaultRule(new RuleId(id),
                new RequestSelector(new KafkaApiKey((short) api), Optional.of(topic), Optional.empty(), Optional.empty(),
                        new Occurrence(1, OccurrenceScope.CLUSTER)),
                RequestPhase.BEFORE_APPLY, new RuleAction.ReturnError(KafkaErrorCode.of(code)));
    }

    @Test
    default void whatTheBackendCannotProveOnTheAdministrationApisIsRefusedNamingExactlyTheMissingIds() {
        requireArming();
        Set<CapabilityId> have = createBackend().capabilities().supported();
        Map<String, FaultRule> cells = Map.of(
                "an error answered after the topic was created", failing("after", 19, 1, 41, RequestPhase.AFTER_APPLY_BEFORE_RESPONSE),
                "an error code no contract proves", failing("unproven", 19, 1, 4242, RequestPhase.BEFORE_APPLY),
                // A topic predicate the backend does not advertise is refused naming its cell: never armed as a rule for every request.
                "a topic selector the backend does not advertise", topicRule("topic-unproven", 19, "any-topic", 41));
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
