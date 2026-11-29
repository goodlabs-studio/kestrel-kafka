// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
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
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * Required of a backend that advertises one of the error cells whose code a Kafka client does not report as what it is (ORKA G11):
 * {@code fault.before-apply.error.api-11.code-30} (JoinGroup GROUP_AUTHORIZATION_FAILED: a consumer is never assigned, so no
 * consumer test can be written), {@code api-1.code-neg1} and {@code api-8.code-neg1} (UNKNOWN_SERVER_ERROR on a Fetch and on an
 * OffsetCommit: a client maps it to a generic exception, retries it or raises a different one), and every
 * {@code fault.before-apply.error.api-22.code-N} (InitProducerId: whatever the code, the protocol contract below, whatever a client
 * then does with the answer; the client recovery is {@link InitProducerIdFaultContract}). This contract is the authoritative verifier
 * of the InitProducerId cells: an advertised one is claimed here for any code, so one it cannot verify fails here and never goes
 * unexamined.
 *
 * <p>So the code is proven where it is written, not where a client interprets it: a request written by hand on a connection of its own
 * is answered with exactly the code, read as encoded; the rule's {@code FaultApplied} is recorded at before apply; the request was
 * not applied, which an independent state witness shows (an OffsetCommit leaves no committed offset, a JoinGroup creates no group);
 * and the rule fires once: the next request of the same kind is the cluster's own and, for the commit, is applied.
 */
public interface RawErrorCodeContract extends BackendContractFixture, ObservationFixture {

    Pattern RAW_ERROR = Pattern.compile("fault\\.before-apply\\.error\\.api-(11|1|8|22)\\.code-(neg1|\\d+)");

    /** The correlation id of the first of the two InitProducerId requests {@link RawErrorTraffic#initProducerIdTwice} writes on one connection. */
    int INITPID_FIRST_CORRELATION = 101;

    /** Whether {@code capability} is proven by this contract and not by the client-driven contract of its API. */
    static boolean isRawErrorId(CapabilityId capability) {
        Matcher m = RAW_ERROR.matcher(capability.value());
        return m.matches() && ((m.group(1).equals("11") && m.group(2).equals("30"))
                || (m.group(1).equals("22") && !m.group(2).equals("neg1"))
                || ((m.group(1).equals("1") || m.group(1).equals("8")) && m.group(2).equals("neg1")));
    }

    /** What a backend's test class supplies: one request written by hand, answered and read as encoded. */
    interface RawErrorTraffic {

        /** The error code the answer to one JoinGroup of {@code group} (an empty member id) reports. */
        int joinGroup(ClusterSession session, String group);

        /** The error code of {@code contract-topic}-0 in the answer to one OffsetCommit of {@code group} at offset 7. */
        int offsetCommit(ClusterSession session, String group);

        /** The error code of {@code contract-topic}-0 in the answer to one Fetch from offset 0. */
        int fetch(ClusterSession session);

        long lastRecordedSequence(ClusterSession session);

        /**
         * Two InitProducerId requests of an idempotent producer (v4, no transactional id) written by hand one after the other on one
         * connection of their own, with correlation ids {@link #INITPID_FIRST_CORRELATION} and the next, and the two answers read as
         * encoded. Nothing here retries or interprets an error.
         */
        default List<InitProducerIdAnswer> initProducerIdTwice(ClusterSession session) {
            throw new UnsupportedOperationException("this traffic cannot write InitProducerId requests by hand");
        }
    }

    /** One InitProducerId answer as it is on the wire. */
    record InitProducerIdAnswer(int correlationId, int errorCode, long producerId, int producerEpoch) {}

    default Optional<RawErrorTraffic> rawErrorTraffic() {
        return Optional.empty();
    }

    @Test
    default void anErrorAClientDoesNotReportAsWhatItIsIsWrittenExactlyAndNothingWasApplied() {
        List<CapabilityId> advertised = createBackend().capabilities().supported().stream()
                .filter(RawErrorCodeContract::isRawErrorId)
                .sorted(Comparator.comparing(CapabilityId::value))
                .toList();
        Assumptions.assumeFalse(advertised.isEmpty(), "no raw-proven error cell is advertised");
        requireObservation();
        requireArming();
        RawErrorTraffic traffic = rawErrorTraffic().orElseThrow(() -> new AssertionError(
                "the backend advertises a raw-proven error cell but its test class supplies no RawErrorTraffic to prove it"));
        String group = "raw-error-group";
        TopicPartition partition = new TopicPartition("contract-topic", 0);

        for (CapabilityId capability : advertised) {
            Matcher cell = RAW_ERROR.matcher(capability.value());
            assertThat(cell.matches()).isTrue();
            int api = Integer.parseInt(cell.group(1));
            int code = cell.group(2).equals("neg1") ? -1 : Integer.parseInt(cell.group(2));
            String id = capability.value();
            FaultRule rule = new FaultRule(new RuleId("raw-" + id),
                    api == 11 || api == 22
                            ? new RequestSelector(new KafkaApiKey((short) api), Optional.empty(), Optional.empty(), Optional.empty(),
                                    new Occurrence(1, OccurrenceScope.CLUSTER))
                            : RequestSelector.of(new KafkaApiKey((short) api), "contract-topic", 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)),
                    RequestPhase.BEFORE_APPLY, new RuleAction.ReturnError(KafkaErrorCode.of(code)));
            assertThat(FaultCapabilities.required(rule)).as("the rule built for %s needs that capability", id).contains(capability);
            ClusterSpecification one = new ClusterSpecification(1, List.of(new TopicSpec("contract-topic", 1)), KafkaTarget.of(3, 7));
            try (ClusterSession session = createBackend().start(one)) {
                ArmedRule armed = session.faults().arm(rule);
                ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.from(armed.replayCursor().getAsLong()));

                if (api == 22) {
                    initProducerIdProtocol(traffic, session, probe, id, code);
                    continue;
                }
                int first = answer(traffic, session, api, group);
                assertThat(first).as("%s: the code the answer carries, read as encoded", id).isEqualTo(code);
                ScenarioEvent.FaultApplied applied = probe.awaitFirst(ScenarioEvent.FaultApplied.class, observationTimeout())
                        .orElseThrow(() -> new AssertionError(id + ": no FaultApplied was recorded"));
                assertThat(applied.phase()).as("%s: recorded at its phase", id).isEqualTo(RequestPhase.BEFORE_APPLY);

                if (api == 8 && state(session, StateQuery.CommittedOffsets.allOf(group)) instanceof StateValue.CommittedOffsetsValue committed) {
                    assertThat(committed.offsets()).as("%s: the refused commit was not applied (state witness)", id).doesNotContainKey(partition);
                }
                if (api == 11 && state(session, new StateQuery.GroupState(group)) instanceof StateValue.GroupStateValue state) {
                    assertThat(state.exists()).as("%s: the refused join created no group (state witness)", id).isFalse();
                }

                int second = answer(traffic, session, api, group);
                assertThat(second).as("%s: the rule fires once, the next request is the cluster's own", id).isNotEqualTo(code);
                if (api == 8 && state(session, StateQuery.CommittedOffsets.allOf(group)) instanceof StateValue.CommittedOffsetsValue committed) {
                    assertThat(committed.offsets()).as("%s: the next commit is applied (state witness)", id).containsEntry(partition, 7L);
                }
                long boundary = traffic.lastRecordedSequence(session);
                assertThat(probe.awaitSequence(boundary, observationTimeout())).as("%s: the trace is delivered", id).isTrue();
                assertThat(probe.events().stream().filter(e -> e instanceof ScenarioEvent.FaultApplied).count())
                        .as("%s: one application", id).isEqualTo(1);
            }
        }
    }

    /**
     * The protocol contract of an InitProducerId error (#282), independent of any client: the first request is answered with exactly the
     * code, its own correlation id and a response that names no producer (id and epoch -1: evidence of the response fields, not of the
     * producer-id state, which this slice does not witness); the rule fires once, on that request; the second request on the same
     * connection is processed normally and given a producer id; and the trace attributes the answer to the request, the match and the
     * fault. What a Kafka client then does with the code is client recovery, driven by {@link InitProducerIdFaultContract}.
     */
    private void initProducerIdProtocol(RawErrorTraffic traffic, ClusterSession session, ObservationProbe probe, String id, int code) {
        List<InitProducerIdAnswer> answers = traffic.initProducerIdTwice(session);
        assertThat(answers).as("%s: two answers", id).hasSize(2);
        InitProducerIdAnswer first = answers.get(0);
        InitProducerIdAnswer second = answers.get(1);
        assertThat(first.correlationId()).as("%s: the answer carries its request correlation id", id).isEqualTo(INITPID_FIRST_CORRELATION);
        assertThat(first.errorCode()).as("%s: the code the answer carries, read as encoded", id).isEqualTo(code);
        assertThat(first.producerId()).as("%s: an error answer names no producer", id).isEqualTo(-1);
        assertThat(first.producerEpoch()).as("%s: an error answer names no epoch", id).isEqualTo(-1);
        assertThat(second.correlationId()).as("%s: the second answer carries its own correlation id", id).isEqualTo(INITPID_FIRST_CORRELATION + 1);
        assertThat(second.errorCode()).as("%s: the rule fires once, the next request on the connection is processed normally", id).isZero();
        assertThat(second.producerId()).as("%s: the second request is given a producer id", id).isNotNegative();

        // A response can reach the client before its event is recorded: wait for the two responses of the two requests themselves, not for
        // a sequence sampled after the client read them.
        assertThat(probe.awaitMatching(events -> initProducerIdExchanges(events).stream().filter(x -> x.written() != null).count() >= 2,
                        observationTimeout()))
                .as("%s: a response is recorded for each of the two InitProducerId requests", id).isTrue();
        List<ScenarioEvent> trace = probe.events();
        List<InitProducerIdExchange> exchanges = initProducerIdExchanges(trace);
        assertThat(exchanges).as("%s: both requests are recorded, each with its response", id).hasSize(2).allMatch(x -> x.written() != null);
        ScenarioEvent.RequestObserved firstRequest = exchanges.get(0).request();
        assertThat(trace).as("%s: one match, on the first request", id).filteredOn(e -> e instanceof ScenarioEvent.RuleMatched)
                .hasSize(1).allMatch(e -> ((ScenarioEvent.RuleMatched) e).requestId().equals(firstRequest.requestId()));
        List<ScenarioEvent.FaultApplied> applied = trace.stream().filter(e -> e instanceof ScenarioEvent.FaultApplied)
                .map(e -> (ScenarioEvent.FaultApplied) e).toList();
        assertThat(applied).as("%s: one application", id).hasSize(1);
        assertThat(applied.get(0).requestId()).as("%s: applied to the first request", id).isEqualTo(firstRequest.requestId());
        assertThat(applied.get(0).phase()).as("%s: recorded at its phase", id).isEqualTo(RequestPhase.BEFORE_APPLY);
        ScenarioEvent.ResponseWritten written = exchanges.get(0).written();
        assertThat(written.error()).as("%s: the recorded response of the first request carries the code", id).hasValue(KafkaErrorCode.of(code));
        assertThat(written.causedBy()).as("%s: the response is caused by the fault", id).hasValue(applied.get(0).eventId());
        assertThat(exchanges.get(1).written().error()).as("%s: the recorded response of the second request is successful", id).isEmpty();
        ObservationAsserts.assertCausalityOfWindow(session, trace);
    }

    /** An InitProducerId request of the trace and the response recorded for it, if one is. */
    record InitProducerIdExchange(ScenarioEvent.RequestObserved request, ScenarioEvent.ResponseWritten written) {}

    private static List<InitProducerIdExchange> initProducerIdExchanges(List<ScenarioEvent> trace) {
        return trace.stream()
                .filter(e -> e instanceof ScenarioEvent.RequestObserved r && r.api().equals(KnownKafkaIds.INIT_PRODUCER_ID))
                .map(e -> (ScenarioEvent.RequestObserved) e)
                .map(r -> new InitProducerIdExchange(r, trace.stream()
                        .filter(w -> w instanceof ScenarioEvent.ResponseWritten x && x.requestId().equals(r.requestId()))
                        .map(w -> (ScenarioEvent.ResponseWritten) w).findFirst().orElse(null)))
                .toList();
    }
    private static int answer(RawErrorTraffic traffic, ClusterSession session, int api, String group) {
        switch (api) {
            case 11:
                return traffic.joinGroup(session, group);
            case 8:
                return traffic.offsetCommit(session, group);
            default:
                return traffic.fetch(session);
        }
    }

    private static StateValue state(ClusterSession session, StateQuery query) {
        StateAnswer answer = session.state().snapshot(StateRequest.unordered(query)).answer();
        assertThat(answer).as("the backend answers the state witness").isInstanceOf(StateAnswer.Present.class);
        return ((StateAnswer.Present) answer).value();
    }

    /** Kept for the test classes that read a map of codes by partition. */
    static int only(Map<Integer, Integer> codes) {
        return codes.get(0);
    }
}
