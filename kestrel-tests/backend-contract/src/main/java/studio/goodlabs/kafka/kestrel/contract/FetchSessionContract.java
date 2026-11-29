// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.FetchSession;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * The fetch session a Fetch carried is reported on its {@code RequestObserved}, read from the
 * request and not made up (ADR-0006). Required of a backend that advertises
 * {@link ObservationCapabilities#FETCH_SESSION}.
 *
 * <p>The independent evidence is KIP-227: the first Fetch of a consumer opens a session with id 0 and
 * epoch 0, and within a session that the broker granted (id above 0) the id stays and the epoch
 * advances by one for each incremental request; epoch -1 is the request that closes the session
 * (what a consumer sends when it is closed) and keeps the id. Nothing else may be reported for a
 * request that is not a Fetch.
 */
public interface FetchSessionContract extends ObservationFixture {

    KafkaApiKey FETCH = KafkaApiKey.of(1);

    @Test
    default void aConsumerOpensASessionWithIdAndEpochZeroAndAGrantedSessionAdvancesItsEpoch() {
        assumeAdvertised(ObservationCapabilities.FETCH_SESSION);
        requireObservation();
        ObservationTraffic traffic = requireTraffic();
        int fetches = 4;

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());

            traffic.sendFetches(session, fetches);

            // The Fetches the assertions below count are awaited as such: the settled response watermark does not cover a Fetch
            // that was in flight when the consumer closed, so their observation is waited for, not assumed from the boundary.
            assertThat(probe.awaitMatching(
                            seen -> seen.stream().filter(e -> e instanceof ScenarioEvent.RequestObserved r && r.api().equals(FETCH))
                                    .count() >= fetches,
                            observationTimeout()))
                    .as("%d Fetch requests are observed", fetches).isTrue();
            long boundary = traffic.lastRecordedSequence(session);
            assertThat(probe.awaitSequence(boundary, observationTimeout())).isTrue();
            List<FetchSession> sessions = probe.events().stream()
                    .filter(ScenarioEvent.RequestObserved.class::isInstance)
                    .map(ScenarioEvent.RequestObserved.class::cast)
                    .filter(r -> r.api().equals(FETCH))
                    .map(r -> r.fetchSession()
                            .orElseThrow(() -> new AssertionError("a Fetch was observed without its session: " + r)))
                    .toList();
            assertThat(sessions).as("the Fetch requests of the stimulus").hasSizeGreaterThanOrEqualTo(fetches);

            assertThat(sessions.get(0).sessionId()).as("the first Fetch opens a session").isZero();
            assertThat(sessions.get(0).sessionEpoch()).as("with the initial epoch").isZero();
            FetchSession previous = sessions.get(0);
            for (FetchSession current : sessions.subList(1, sessions.size())) {
                if (current.sessionEpoch() == -1) {
                    assertThat(current.sessionId())
                            .as("the request that closes a session names that session")
                            .isEqualTo(previous.sessionId());
                    assertThat(current).as("closing is the last request of the session").isSameAs(sessions.get(sessions.size() - 1));
                } else if (current.sessionId() != 0) {
                    if (previous.sessionId() != 0) {
                        assertThat(current.sessionId()).as("a granted session keeps its id").isEqualTo(previous.sessionId());
                        assertThat(current.sessionEpoch())
                                .as("and advances its epoch by one for each incremental Fetch")
                                .isEqualTo(previous.sessionEpoch() + 1);
                    } else {
                        assertThat(current.sessionEpoch()).as("the first incremental Fetch after the grant").isEqualTo(1);
                    }
                }
                previous = current;
            }
        }
    }

    @Test
    default void aRequestThatIsNotAFetchIsNeverGivenASession() {
        assumeAdvertised(ObservationCapabilities.FETCH_SESSION);
        requireObservation();
        ObservationTraffic traffic = requireTraffic();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());

            traffic.sendRequest(session);

            long boundary = traffic.lastRecordedSequence(session);
            assertThat(probe.awaitSequence(boundary, observationTimeout())).isTrue();
            assertThat(probe.events())
                    .filteredOn(ScenarioEvent.RequestObserved.class::isInstance)
                    .map(ScenarioEvent.RequestObserved.class::cast)
                    .filteredOn(r -> !r.api().equals(FETCH))
                    .as("a request that is not a Fetch has no fetch session")
                    .isNotEmpty()
                    .allSatisfy(r -> assertThat(r.fetchSession()).isEmpty());
        }
    }
}
