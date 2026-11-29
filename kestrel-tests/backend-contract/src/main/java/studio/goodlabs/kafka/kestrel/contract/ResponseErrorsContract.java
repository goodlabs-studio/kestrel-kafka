// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.PartitionReference;
import studio.goodlabs.kafka.kestrel.domain.event.ResponseErrors;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.event.TopicReference;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.contract.ObservationTraffic.HandRequest;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;

/**
 * What a response reported, top level and per entity, is read from the response frame and recorded on
 * its {@code ResponseWritten} (ADR-0006). Required of a backend that advertises
 * {@link ObservationCapabilities#RESPONSE_ERRORS}.
 *
 * <p>The independent evidence is the protocol, caused by an unmodified client. A consumer that seeks
 * far beyond the end of the log is answered with {@code OFFSET_OUT_OF_RANGE} for that partition and a
 * top-level code of {@code NONE}: the very case a trace that kept only the top level would show as
 * clean. A Produce reports a code per partition and has no top-level code, and a code of 0 is a
 * carried value, not an absent one.
 */
public interface ResponseErrorsContract extends ObservationFixture {

    KafkaApiKey FETCH = KafkaApiKey.of(1);
    KafkaApiKey OFFSET_FETCH = KafkaApiKey.of(9);
    PartitionReference CONTRACT_PARTITION =
            new PartitionReference(new TopicReference.Resolved("contract-topic"), 0);
    KafkaErrorCode NONE = KafkaErrorCode.of(0);
    KafkaErrorCode OFFSET_OUT_OF_RANGE = KafkaErrorCode.of(1);

    @Test
    default void aPartitionErrorUnderASuccessfulTopLevelCodeIsReported() {
        assumeAdvertised(ObservationCapabilities.RESPONSE_ERRORS);
        requireObservation();
        ObservationTraffic traffic = requireTraffic();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());

            traffic.fetchBeyondTheEndOfTheLog(session);

            // The response is recorded after its write returns, so wait for the one that carries the error.
            List<ResponseErrors> fetches = responsesOf(session, probe, traffic, FETCH,
                    answered -> answered.stream().anyMatch(e -> e.errorFor(CONTRACT_PARTITION).isPresent()));
            assertThat(fetches)
                    .as("a Fetch response reports the error of the partition the consumer asked beyond the log")
                    .anySatisfy(errors -> {
                        assertThat(errors.errorFor(CONTRACT_PARTITION)).contains(OFFSET_OUT_OF_RANGE);
                        assertThat(errors.topLevel())
                                .as("the top-level code is a carried NONE, so the partition error is not at the top")
                                .contains(NONE);
                    });
        }
    }

    /**
     * From version 8 an OffsetFetch response is a list of groups, each with its own topics and
     * partitions. The group's own code and the code of the partition under it are both reported, and
     * the partition is reported under its group, so another group's code for it cannot be mistaken for
     * this one's. (Before version 8 the partitions are at the top, and that form is accepted too.)
     */
    @Test
    default void anOffsetFetchReportsItsGroupAndThePartitionUnderIt() {
        assumeAdvertised(ObservationCapabilities.RESPONSE_ERRORS);
        requireObservation();
        ObservationTraffic traffic = requireTraffic();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());

            traffic.runStaticGroupMember(session, GroupMemberContract.GROUP, GroupMemberContract.INSTANCE);

            List<ResponseErrors> fetched = responsesOf(session, probe, traffic, OFFSET_FETCH,
                    answered -> answered.stream().anyMatch(e -> e.errorFor(CONTRACT_PARTITION).isPresent()
                            || e.errorFor(GroupMemberContract.GROUP, CONTRACT_PARTITION).isPresent()));
            assertThat(fetched).as("the member asked for its committed offsets").isNotEmpty();
            assertThat(fetched).anySatisfy(errors -> {
                boolean nested = errors.entities().stream()
                        .anyMatch(e -> e.entity().equals(new ResponseErrors.Entity.Group(GroupMemberContract.GROUP)));
                if (nested) {
                    assertThat(errors.errorFor(GroupMemberContract.GROUP, CONTRACT_PARTITION))
                            .as("the partition is reported under its group, with its code, and not lost under the group")
                            .contains(NONE);
                    assertThat(errors.errorFor(CONTRACT_PARTITION))
                            .as("and it is not reported outside the group as well")
                            .isEmpty();
                } else {
                    assertThat(errors.errorFor(CONTRACT_PARTITION)).contains(NONE);
                }
            });
        }
    }

    @Test
    default void aProduceReportsACodePerPartitionAndNoTopLevelCodeAndZeroIsACarriedValue() {
        assumeAdvertised(ObservationCapabilities.RESPONSE_ERRORS);
        requireObservation();
        ObservationTraffic traffic = requireTraffic();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());

            traffic.sendRequest(session);

            List<ResponseErrors> produces = responsesOf(session, probe, traffic, KnownKafkaIds.PRODUCE,
                    answered -> !answered.isEmpty());
            assertThat(produces).as("the Produce was answered").isNotEmpty();
            for (ResponseErrors errors : produces) {
                assertThat(errors.topLevel()).as("a Produce response has no top-level code").isEmpty();
                assertThat(errors.errorFor(CONTRACT_PARTITION))
                        .as("a successful partition reports NONE; it is not left out")
                        .contains(NONE);
                assertThat(errors.completeEntities()).as("a small response is not truncated").isPresent();
            }
        }
    }

    KafkaErrorCode UNSUPPORTED_SASL_MECHANISM = KafkaErrorCode.of(33);
    KafkaErrorCode UNKNOWN_TOPIC_OR_PARTITION = KafkaErrorCode.of(3);
    KafkaErrorCode UNKNOWN_SUBSCRIPTION_ID = KafkaErrorCode.of(117);
    String MISSING_TOPIC = "missing-topic";
    /** The wire type of a topic resource in DescribeConfigs. */
    int TOPIC_RESOURCE = 2;

    /**
     * The answer to a hand-written request, as the backend wrote it and as the event of that answer reports it. The
     * independent witness (the frame read by a reader that is not the decoding of the backend) is checked first against what
     * the protocol says the answer must be, so that "the event equals the witness" cannot hold between two wrong things; then
     * the trace must hold exactly one request of the API, exactly one response attributed to that very request, and the errors
     * of that response must be the witness's, entry for entry.
     */
    private void anAnswerIsReportedAsWritten(HandRequest request, Consumer<ResponseErrors> theWireSays) {
        assumeAdvertised(ObservationCapabilities.RESPONSE_ERRORS);
        requireObservation();
        ObservationTraffic traffic = requireTraffic();
        KafkaApiKey api = KafkaApiKey.of(request.api());
        ClusterSpecification sample = sampleSpec();
        ClusterSpecification spec = request.needsKafka40()
                ? new ClusterSpecification(sample.brokers(), sample.topics(), KafkaTarget.of(4, 0))
                : sample;

        try (ClusterSession session = createBackend().start(spec)) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());

            ResponseErrors wire = traffic.askByHand(session, request);

            theWireSays.accept(wire);
            long boundary = traffic.lastRecordedSequence(session);
            assertThat(probe.awaitSequence(boundary, observationTimeout())).isTrue();
            assertThat(probe.awaitMatching(
                            events -> events.stream().anyMatch(e -> e instanceof ScenarioEvent.ResponseWritten w
                                    && isTo(events, w, api)),
                            observationTimeout()))
                    .as("the response to the %s was recorded", request)
                    .isTrue();
            List<ScenarioEvent> events = probe.events();
            List<ScenarioEvent.RequestObserved> asked = events.stream()
                    .filter(ScenarioEvent.RequestObserved.class::isInstance)
                    .map(ScenarioEvent.RequestObserved.class::cast)
                    .filter(r -> r.api().equals(api))
                    .toList();
            assertThat(asked).as("exactly one request of api %d was observed", request.api()).hasSize(1);
            List<ScenarioEvent.ResponseWritten> written = events.stream()
                    .filter(ScenarioEvent.ResponseWritten.class::isInstance)
                    .map(ScenarioEvent.ResponseWritten.class::cast)
                    .filter(w -> w.requestId().equals(asked.get(0).requestId()))
                    .toList();
            assertThat(written).as("exactly one response is attributed to that request").hasSize(1);
            assertThat(written.get(0).errors())
                    .as("the response reports the errors of the frame that was written, not an absent value")
                    .isPresent();
            assertThat(written.get(0).errors().get().topLevel())
                    .as("the top-level code is what the wire carried")
                    .isEqualTo(wire.topLevel());
            assertThat(written.get(0).errors().get().entities())
                    .as("every entity is reported with its identity and the code the wire carried")
                    .isEqualTo(wire.entities());
            assertThat(written.get(0).errors().get().entitiesTruncated()).isFalse();
        }
    }

    /**
     * A SaslHandshake for a mechanism the broker does not offer is answered UNSUPPORTED_SASL_MECHANISM, and the code that is
     * reported is the one of the frame written (a transport that substitutes the answer reports the substitute): a scenario
     * that must show the backend answered reads it here.
     */
    @Test
    default void aSaslHandshakeAnsweredUnsupportedMechanismReportsThatCodeAtTheTopLevelAndNothingElse() {
        anAnswerIsReportedAsWritten(HandRequest.SASL_HANDSHAKE_UNSUPPORTED_MECHANISM, wire -> {
            assertThat(wire.topLevel()).as("the wire carried UNSUPPORTED_SASL_MECHANISM").contains(UNSUPPORTED_SASL_MECHANISM);
            assertThat(wire.entities()).isEmpty();
        });
    }

    @Test
    default void aSaslHandshakeThatIsAcceptedReportsNoneAndNotAnError() {
        anAnswerIsReportedAsWritten(HandRequest.SASL_HANDSHAKE_SUPPORTED_MECHANISM, wire -> {
            assertThat(wire.topLevel()).as("the wire carried NONE").contains(NONE);
            assertThat(wire.entities()).isEmpty();
        });
    }

    @Test
    default void aPushTelemetryUnderAnUnknownSubscriptionReportsItsTopLevelCode() {
        anAnswerIsReportedAsWritten(HandRequest.PUSH_TELEMETRY_UNKNOWN_SUBSCRIPTION, wire -> {
            assertThat(wire.topLevel()).as("the wire carried UNKNOWN_SUBSCRIPTION_ID").contains(UNKNOWN_SUBSCRIPTION_ID);
            assertThat(wire.entities()).isEmpty();
        });
    }

    /** One code per resource, named by its type and name, so the missing topic is told from the one that exists; no top-level code. */
    @Test
    default void aDescribeConfigsReportsACodePerResourceWithItsIdentityAndNoTopLevelCode() {
        anAnswerIsReportedAsWritten(HandRequest.DESCRIBE_CONFIGS_PRESENT_AND_MISSING_TOPIC, wire -> {
            assertThat(wire.topLevel()).as("a DescribeConfigs response has no top-level code").isEmpty();
            assertThat(wire.entities()).containsExactly(
                    new ResponseErrors.EntityError(new ResponseErrors.Entity.ConfigResource(TOPIC_RESOURCE, "contract-topic"), NONE),
                    new ResponseErrors.EntityError(
                            new ResponseErrors.Entity.ConfigResource(TOPIC_RESOURCE, MISSING_TOPIC), UNKNOWN_TOPIC_OR_PARTITION));
        });
    }

    /** One code per partition asked about, topic and partition named; no top-level code. */
    @Test
    default void anOffsetForLeaderEpochReportsACodePerPartitionAndNoTopLevelCode() {
        anAnswerIsReportedAsWritten(HandRequest.OFFSET_FOR_LEADER_EPOCH_PRESENT_AND_MISSING_TOPIC, wire -> {
            assertThat(wire.topLevel()).as("an OffsetForLeaderEpoch response has no top-level code").isEmpty();
            assertThat(wire.entities()).containsExactly(
                    new ResponseErrors.EntityError(new ResponseErrors.Entity.Partition(CONTRACT_PARTITION), NONE),
                    new ResponseErrors.EntityError(
                            new ResponseErrors.Entity.Partition(new PartitionReference(new TopicReference.Resolved(MISSING_TOPIC), 0)),
                            UNKNOWN_TOPIC_OR_PARTITION));
        });
    }

    /**
     * The error details of every response to a request of {@code api}, once {@code ready} holds for the
     * ones recorded so far. The response is recorded after its write returns, so it can trail both the
     * client's receipt and the sequence the stimulus reported; it is waited for, never assumed absent.
     */
    private List<ResponseErrors> responsesOf(
            ClusterSession session,
            ObservationProbe probe,
            ObservationTraffic traffic,
            KafkaApiKey api,
            java.util.function.Predicate<List<ResponseErrors>> ready) {
        long boundary = traffic.lastRecordedSequence(session);
        assertThat(probe.awaitSequence(boundary, observationTimeout())).isTrue();
        assertThat(probe.awaitMatching(events -> ready.test(responsesTo(events, api)), observationTimeout()))
                .as("the responses the contract depends on were recorded")
                .isTrue();
        List<ScenarioEvent> events = probe.events();
        return events.stream()
                .filter(ScenarioEvent.ResponseWritten.class::isInstance)
                .map(ScenarioEvent.ResponseWritten.class::cast)
                .filter(w -> isTo(events, w, api))
                .map(w -> w.errors()
                        .orElseThrow(() -> new AssertionError("a response was written without its errors: " + w)))
                .toList();
    }

    private static List<ResponseErrors> responsesTo(List<ScenarioEvent> events, KafkaApiKey api) {
        return events.stream()
                .filter(ScenarioEvent.ResponseWritten.class::isInstance)
                .map(ScenarioEvent.ResponseWritten.class::cast)
                .filter(w -> isTo(events, w, api))
                .flatMap(w -> w.errors().stream())
                .toList();
    }

    private static boolean isTo(List<ScenarioEvent> events, ScenarioEvent.ResponseWritten response, KafkaApiKey api) {
        return events.stream().anyMatch(e -> e instanceof ScenarioEvent.RequestObserved r
                && r.requestId().equals(response.requestId())
                && r.api().equals(api));
    }
}
