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
import org.junit.jupiter.api.Test;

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
