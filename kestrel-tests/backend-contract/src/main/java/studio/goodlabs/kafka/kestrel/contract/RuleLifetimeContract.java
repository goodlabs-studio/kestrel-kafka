// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Comparator;
import java.util.List;
import java.util.OptionalInt;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule;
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
 * Required of a backend that advertises {@code fault.lifetime.counted} or {@code fault.lifetime.persistent} (ADR-0015
 * amendment, "rule lifetimes"): a rule goes on firing for more than one matching request, and stops when it should. The
 * counting unit is still the request; the lifetime only changes how many requests a rule acts on.
 *
 * <ul>
 *   <li><b>counted</b>: given a rule that fails 2 Produces from the 2nd on, when a client produces four times, then the 1st
 *       and 4th are acknowledged, the 2nd and 3rd are told the error, and the trace shows the rule matched and applied exactly
 *       twice, each time on a different request;
 *   <li><b>persistent</b>: given a rule that fails every Produce from the 1st on, then every Produce fails while it is armed,
 *       and once it is disarmed the next one is acknowledged and the rule fires no more.
 * </ul>
 */
public interface RuleLifetimeContract extends ObservationFixture {

    CapabilityId COUNTED = new CapabilityId("fault.lifetime.counted");
    CapabilityId PERSISTENT = new CapabilityId("fault.lifetime.persistent");

    /** Whether this contract applies to a capability. */
    static boolean isLifetimeId(CapabilityId id) {
        return id.equals(COUNTED) || id.equals(PERSISTENT);
    }

    /** The Produce error a client is told, so the rule's effect is read from the client: any advertised before-apply code but 46. */
    private int surfacedCode() {
        return createBackend().capabilities().supported().stream()
                .map(CapabilityId::value)
                .map(id -> java.util.regex.Pattern.compile("fault\\.before-apply\\.error\\.api-0\\.code-(\\d+)").matcher(id))
                .filter(java.util.regex.Matcher::matches)
                .mapToInt(m -> Integer.parseInt(m.group(1)))
                .filter(code -> !FaultExecutionContract.CLIENT_ABSORBED_PRODUCE_ERRORS.contains(code))
                .sorted()
                .findFirst()
                .orElseThrow(() -> new AssertionError("a Produce error a client surfaces is advertised, so a lifetime can be read"));
    }

    private static FaultRule rule(String id, int code, Occurrence occurrence) {
        return new FaultRule(
                new RuleId(id),
                RequestSelector.of(new KafkaApiKey((short) 0), "contract-topic", 0, occurrence),
                RequestPhase.BEFORE_APPLY,
                new RuleAction.ReturnError(KafkaErrorCode.of(code)));
    }

    private static long count(List<ScenarioEvent> trace, Class<? extends ScenarioEvent> type) {
        return trace.stream().filter(type::isInstance).count();
    }

    @Test
    default void aCountedRuleFiresForTheNextNMatchingRequestsAndThenStops() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(COUNTED), "no counted lifetime is advertised");
        requireObservation();
        requireArming();
        int code = surfacedCode();
        FaultRule rule = rule("counted", code, new Occurrence(2, OccurrenceScope.TOPIC_PARTITION, 2));
        assertThat(FaultCapabilities.required(rule)).as("a counted rule needs its lifetime capability").contains(COUNTED);

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationTraffic traffic = requireTraffic();
            ArmedRule armed = session.faults().arm(rule);
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.from(armed.replayCursor().getAsLong()));

            ObservationTraffic.ProduceResult first = traffic.produce(session);
            ObservationTraffic.ProduceResult second = traffic.produce(session);
            ObservationTraffic.ProduceResult third = traffic.produce(session);
            ObservationTraffic.ProduceResult fourth = traffic.produce(session);

            assertThat(first.acknowledged()).as("the 1st precedes the rule").isTrue();
            assertThat(second.errorCode()).as("the 2nd is the rule's first").isEqualTo(OptionalInt.of(code));
            assertThat(third.errorCode()).as("the 3rd is the rule's second").isEqualTo(OptionalInt.of(code));
            assertThat(fourth.acknowledged()).as("the rule has fired twice and stops").isTrue();

            long boundary = traffic.lastRecordedSequence(session);
            assertThat(probe.awaitSequence(boundary, observationTimeout()))
                    .as("the trace is delivered; subscription error %s", probe.error()).isTrue();
            List<ScenarioEvent> trace = probe.events();
            assertThat(count(trace, ScenarioEvent.RuleMatched.class)).as("matched exactly twice").isEqualTo(2);
            assertThat(count(trace, ScenarioEvent.FaultApplied.class)).as("applied exactly twice").isEqualTo(2);
            assertThat(trace.stream()
                            .filter(e -> e instanceof ScenarioEvent.FaultApplied)
                            .map(e -> ((ScenarioEvent.FaultApplied) e).requestId())
                            .distinct()
                            .count())
                    .as("each firing is on a request of its own").isEqualTo(2);
            ObservationAsserts.assertCausalityOfWindow(session, trace);
        }
    }

    @Test
    default void aPersistentRuleFiresForEveryMatchingRequestUntilItIsDisarmed() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(PERSISTENT), "no persistent lifetime is advertised");
        requireObservation();
        requireArming();
        int code = surfacedCode();
        FaultRule rule = rule("forever", code, Occurrence.persistent(1, OccurrenceScope.TOPIC_PARTITION));
        assertThat(FaultCapabilities.required(rule)).contains(PERSISTENT);

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationTraffic traffic = requireTraffic();
            ArmedRule armed = session.faults().arm(rule);
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.from(armed.replayCursor().getAsLong()));

            for (int i = 1; i <= 3; i++) {
                assertThat(traffic.produce(session).errorCode())
                        .as("produce %d fails while the rule is armed", i).isEqualTo(OptionalInt.of(code));
            }
            session.faults().disarm(rule.id());
            assertThat(traffic.produce(session).acknowledged()).as("a disarmed rule fires no more").isTrue();

            long boundary = traffic.lastRecordedSequence(session);
            assertThat(probe.awaitSequence(boundary, observationTimeout()))
                    .as("the trace is delivered; subscription error %s", probe.error()).isTrue();
            assertThat(count(probe.events(), ScenarioEvent.FaultApplied.class)).as("applied once per failed produce").isEqualTo(3);
        }
    }
}
