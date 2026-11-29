// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultCapabilities;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;

/**
 * Required of a backend that advertises {@code fault.before-send.patch.api-N.<mode>} for a frame corruption (ADR-0015
 * amendment, "frame corruption"): one answer is written spoiled, and nothing else changes. A request written by hand on the
 * wire, and the answer read as bytes, is the witness (no client library interprets or repairs a frame):
 *
 * <ul>
 *   <li>{@code wrong-correlation-id}: the frame is whole and carries another correlation id than the request's;
 *   <li>{@code garbage-body}: the frame is whole, carries the request's correlation id, and its body is not a response;
 *   <li>{@code truncate}: only part of the frame arrives, and the connection is lost; {@code truncate.keep-bytes}: exactly {@link #KEEP} bytes
 *       of it arrive (the length prefix included) where {@code truncate} cuts it at half;
 *   <li>the rule fires once, and the next answer to the same request is the genuine one;
 *   <li>the trace shows the rule armed, matched and applied at {@code BEFORE_SEND}; a whole frame is the recorded response of
 *       its request, attributed to the fault; a truncated frame is never recorded as a response, and the loss of its
 *       connection is caused by the fault.
 * </ul>
 */
public interface FrameCorruptionContract extends ObservationFixture {

    String TOPIC = "contract-topic";
    Pattern CORRUPTION = Pattern.compile("fault\\.before-send\\.patch\\.api-(\\d+)\\.(wrong-correlation-id|garbage-body|truncate|truncate\\.keep-bytes)");

    /** What a client got back for one request written by hand: the frame as bytes. */
    record Answer(boolean complete, int correlation, boolean decodes, int received) {
        /** An answer whose size on the wire is not read: {@code received} is -1. */
        public Answer(boolean complete, int correlation, boolean decodes) {
            this(complete, correlation, decodes, -1);
        }
    }

    /** The bytes of the frame (its length prefix included) the keep-bytes cell asks to keep; the original keeps nine: prefix, correlation id and one byte. */
    int KEEP = 9;

    /** How a backend's test class sends a request by hand and reads the answer as bytes. */
    interface CorruptionTraffic {

        long lastRecordedSequence(ClusterSession session);

        /**
         * One request of {@code api} (0 for a Produce of one record to {@code contract-topic}-0, 3 for a Metadata of the topic) on
         * a connection of its own, sent with correlation id 1.
         */
        Answer request(ClusterSession session, int api);
    }

    default Optional<CorruptionTraffic> corruptionTraffic() {
        return Optional.empty();
    }

    /** Whether {@code capability} is a frame corruption cell. */
    static boolean isCorruptionId(CapabilityId capability) {
        return CORRUPTION.matcher(capability.value()).matches();
    }

    private CorruptionTraffic requireCorruptionTraffic() {
        return corruptionTraffic().orElseThrow(() -> new AssertionError(
                "the backend advertises a frame corruption but its test class supplies no CorruptionTraffic to prove it"));
    }

    private static ResponsePatch.CorruptFrame.Mode modeOf(String kind) {
        for (ResponsePatch.CorruptFrame.Mode mode : ResponsePatch.CorruptFrame.Mode.values()) {
            if (mode.kind().equals(kind)) {
                return mode;
            }
        }
        throw new AssertionError("the corruption " + kind + " has no case in this contract, so it cannot be proven");
    }

    @Test
    default void everyAdvertisedFrameCorruptionSpoilsOneAnswerAndNothingElse() {
        List<CapabilityId> advertised = createBackend().capabilities().supported().stream()
                .filter(FrameCorruptionContract::isCorruptionId)
                .sorted(Comparator.comparing(CapabilityId::value))
                .toList();
        Assumptions.assumeFalse(advertised.isEmpty(), "no frame corruption is advertised");
        requireObservation();
        requireArming();
        CorruptionTraffic traffic = requireCorruptionTraffic();

        for (CapabilityId capability : advertised) {
            Matcher cell = CORRUPTION.matcher(capability.value());
            assertThat(cell.matches()).isTrue();
            String id = capability.value();
            int api = Integer.parseInt(cell.group(1));
            boolean keep = cell.group(2).endsWith(".keep-bytes");
            ResponsePatch.CorruptFrame.Mode mode = modeOf(keep ? "truncate" : cell.group(2));
            try (ClusterSession session = createBackend().start(
                    new ClusterSpecification(1, List.of(new TopicSpec(TOPIC, 1)), KafkaTarget.of(3, 7)))) {
                Answer genuine = traffic.request(session, api);
                assertThat(genuine.complete() && genuine.correlation() == 1 && genuine.decodes())
                        .as("%s: the genuine answer is whole, answers the request and decodes: %s", id, genuine).isTrue();

                RequestSelector selector = api == 3
                        ? new RequestSelector(new KafkaApiKey((short) 3), Optional.empty(), Optional.empty(), Optional.empty(),
                                new Occurrence(1, OccurrenceScope.CLUSTER))
                        : RequestSelector.of(new KafkaApiKey((short) api), TOPIC, 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION));
                FaultRule rule = new FaultRule(new RuleId("corrupt-" + mode.kind()), selector, RequestPhase.BEFORE_SEND,
                        new RuleAction.PatchResponse(List.of(keep ? ResponsePatch.CorruptFrame.truncateKeeping(KEEP) : new ResponsePatch.CorruptFrame(mode))));
                assertThat(FaultCapabilities.required(rule)).as("the rule built for %s needs that capability", id).contains(capability);
                session.faults().arm(rule);
                // From the start of the session: the order and causality of the whole trace is asserted below, and a response
                // recorded after the arming can answer a request that was recorded before it (the genuine request above).
                ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.startOfSession());

                Answer spoiled = traffic.request(session, api);
                switch (mode) {
                    case WRONG_CORRELATION_ID:
                        assertThat(spoiled.complete()).as("%s: the frame is whole", id).isTrue();
                        assertThat(spoiled.correlation()).as("%s: with another correlation id than the request's", id).isNotEqualTo(1);
                        break;
                    case GARBAGE_BODY:
                        assertThat(spoiled.complete()).as("%s: the frame is whole", id).isTrue();
                        assertThat(spoiled.correlation()).as("%s: with the request's correlation id", id).isEqualTo(1);
                        assertThat(spoiled.decodes()).as("%s: and a body that is not a response", id).isFalse();
                        break;
                    default:
                        assertThat(spoiled.complete()).as("%s: only part of the frame arrives", id).isFalse();
                        if (keep) {
                            assertThat(spoiled.received()).as("%s: exactly the bytes asked for arrive, the length prefix included", id).isEqualTo(KEEP);
                        } else if (spoiled.received() >= 0) {
                            assertThat(spoiled.received()).as("%s: without keep_bytes the cut is the backend's own, not the nine of keep-bytes", id)
                                    .isNotEqualTo(KEEP);
                        }
                }
                assertThat(traffic.request(session, api))
                        .as("%s: the rule fired once, so the next answer is the genuine one", id).isEqualTo(genuine);

                ScenarioEvent.FaultApplied applied = probe.awaitFirst(ScenarioEvent.FaultApplied.class, observationTimeout())
                        .orElseThrow(() -> new AssertionError(id + ": no FaultApplied was recorded"));
                assertThat(applied.ruleId()).isEqualTo(rule.id());
                assertThat(applied.phase()).as("%s: it names its phase", id).isEqualTo(RequestPhase.BEFORE_SEND);
                // What concludes the spoiled request is awaited by its identity: a truncated frame ends in the loss of its connection,
                // which is not a response write and is not covered by the settled response watermark; a whole frame ends in the
                // response written for it. Both are caused by the fault.
                boolean endsInTheLossOfTheConnection = mode == ResponsePatch.CorruptFrame.Mode.TRUNCATE;
                assertThat(probe.awaitMatching(seen -> seen.stream().anyMatch(e -> endsInTheLossOfTheConnection
                                        ? e instanceof ScenarioEvent.ConnectionClosed c
                                                && c.requestId().equals(Optional.of(applied.requestId()))
                                                && c.causedBy().equals(Optional.of(applied.eventId()))
                                        : e instanceof ScenarioEvent.ResponseWritten w
                                                && w.requestId().equals(applied.requestId())
                                                && w.causedBy().equals(Optional.of(applied.eventId()))),
                                observationTimeout()))
                        .as("%s: the spoiled request's conclusion is recorded; subscription error %s", id, probe.error()).isTrue();
                long boundary = traffic.lastRecordedSequence(session);
                assertThat(probe.awaitSequence(boundary, observationTimeout()))
                        .as("%s: the trace is delivered; subscription error %s", id, probe.error()).isTrue();
                List<ScenarioEvent> events = probe.events();
                long responses = events.stream()
                        .filter(e -> e instanceof ScenarioEvent.ResponseWritten w
                                && w.requestId().equals(applied.requestId())
                                && w.causedBy().equals(Optional.of(applied.eventId())))
                        .count();
                long closes = events.stream()
                        .filter(e -> e instanceof ScenarioEvent.ConnectionClosed c
                                && c.requestId().equals(Optional.of(applied.requestId()))
                                && c.causedBy().equals(Optional.of(applied.eventId())))
                        .count();
                if (mode == ResponsePatch.CorruptFrame.Mode.TRUNCATE) {
                    assertThat(events.stream().filter(e -> e instanceof ScenarioEvent.ResponseWritten w
                                    && w.requestId().equals(applied.requestId())).count())
                            .as("%s: a truncated frame is never recorded as a response", id).isZero();
                    assertThat(closes).as("%s: the loss of its connection is caused by the fault", id).isEqualTo(1);
                } else {
                    assertThat(responses).as("%s: a whole frame is the recorded response of its request, attributed to the fault", id)
                            .isEqualTo(1);
                }
                ObservationAsserts.assertOrderAndCausality(events);
            }
        }
    }
}
