// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason;
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionId;
import studio.goodlabs.kafka.kestrel.domain.event.EventTrace;
import studio.goodlabs.kafka.kestrel.domain.event.RequestFilter;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

/**
 * Connection identity (ADR-0006, #120). Required of a backend that advertises one of
 * {@link ObservationCapabilities#REQUEST_CONNECTION}, {@link ObservationCapabilities#RESPONSE_CONNECTION}
 * or {@link ObservationCapabilities#CONNECTION_CLOSED_CONNECTION}; each test applies only to the ones
 * it advertises. A backend that does not advertise one and whose test class implements this contract is
 * held to the opposite promise: the events of that type carry no connection, because absent stays
 * absent and is never defaulted.
 *
 * <p>The evidence is the client. Two clients each send the same number of Produce requests over
 * connections of their own and close; the trace must tell the two apart by identity, give every
 * request of one client the connection it had, put each response on the connection of its request,
 * and report exactly one close per connection.
 */
public interface ConnectionIdentityContract extends ObservationFixture {

    int CLIENTS = 2;
    int PRODUCES_PER_CLIENT = 2;

    @Test
    default void requestsOfTwoClientsAreToldApartAndOneConnectionsRequestsShareOneIdentity() {
        assumeAdvertised(ObservationCapabilities.REQUEST_CONNECTION);
        requireObservation();
        ObservationTraffic traffic = requireTraffic();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());

            runClients(session, probe, traffic);
            EventTrace trace = settle(session, probe, traffic);

            Map<ConnectionId, Long> perConnection = trace.requests().stream()
                    .map(v -> v.request())
                    .filter(r -> r.api().equals(KnownKafkaIds.PRODUCE))
                    .peek(r -> assertThat(r.connection())
                            .as("an attributed request names its connection (%s)", r.requestId())
                            .isPresent())
                    .collect(Collectors.groupingBy(r -> r.connection().orElseThrow(), LinkedHashMap::new, Collectors.counting()));
            assertThat(perConnection)
                    .as("each client's Produce requests were on one connection of its own, so the clients are told apart")
                    .hasSize(CLIENTS);
            assertThat(perConnection.values()).as("one connection's requests share one identity").containsOnly((long) PRODUCES_PER_CLIENT);

            ConnectionId first = perConnection.keySet().iterator().next();
            assertThat(trace.requests(RequestFilter.any().api(KnownKafkaIds.PRODUCE).connection(first)))
                    .as("the filter selects exactly that connection's requests")
                    .hasSize(PRODUCES_PER_CLIENT);
        }
    }

    @Test
    default void aResponseIsOnTheConnectionOfItsRequest() {
        assumeAdvertised(ObservationCapabilities.REQUEST_CONNECTION);
        assumeAdvertised(ObservationCapabilities.RESPONSE_CONNECTION);
        requireObservation();
        ObservationTraffic traffic = requireTraffic();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());

            runClients(session, probe, traffic);
            EventTrace trace = settle(session, probe, traffic);

            long checked = trace.requests().stream()
                    .filter(v -> v.request().api().equals(KnownKafkaIds.PRODUCE) && v.response().isPresent())
                    .peek(v -> assertThat(v.response().get().connection())
                            .as("the response to %s names a connection, the one its request had", v.request().requestId())
                            .isEqualTo(v.request().connection()))
                    .count();
            assertThat(checked).as("every Produce was answered").isEqualTo((long) CLIENTS * PRODUCES_PER_CLIENT);
        }
    }

    @Test
    default void eachConnectionIsClosedOnceWithItsIdAndTheReasonTheClientCaused() {
        assumeAdvertised(ObservationCapabilities.REQUEST_CONNECTION);
        assumeAdvertised(ObservationCapabilities.CONNECTION_CLOSED_CONNECTION);
        assumeAdvertised(ObservationCapabilities.CONNECTION_CLOSED);
        requireObservation();
        ObservationTraffic traffic = requireTraffic();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());

            runClients(session, probe, traffic);
            // The clients closed their connections; a close is recorded when the backend notices it.
            assertThat(probe.awaitMatching(
                            seen -> producesConnections(seen).stream().allMatch(c -> seen.stream().anyMatch(e ->
                                    e instanceof ScenarioEvent.ConnectionClosed cc && cc.connection().equals(Optional.of(c)))),
                            observationTimeout()))
                    .as("every connection a Produce used was reported closed")
                    .isTrue();
            // The trace refuses a connection closed twice, so building it is part of the assertion.
            EventTrace trace = ObservationAsserts.validTrace(probe.events());

            for (ConnectionId connection : producesConnections(probe.events())) {
                List<ScenarioEvent.ConnectionClosed> closes = trace.closesOf(connection);
                assertThat(closes).as("one close for %s", connection).hasSize(1);
                assertThat(closes.get(0).reason()).isEqualTo(ConnectionCloseReason.PEER);
            }
            assertThat(trace.events().stream()
                            .filter(ScenarioEvent.ConnectionClosed.class::isInstance)
                            .map(ScenarioEvent.ConnectionClosed.class::cast)
                            .filter(c -> c.connection().isEmpty()))
                    .as("a backend that names connections names every close")
                    .isEmpty();
        }
    }

    @Test
    default void aConnectionClosedByAFaultIsTheConnectionOfTheRequestThatCausedIt() {
        assumeAdvertised(ObservationCapabilities.REQUEST_CONNECTION);
        assumeAdvertised(ObservationCapabilities.CONNECTION_CLOSED_CONNECTION);
        assumeAdvertised(ObservationCapabilities.CONNECTION_CLOSED);
        assumeAdvertised(ObservationCapabilities.FAULT_APPLIED);
        assumeAdvertised(CoreCapabilities.FAULT_ARMING);
        requireObservation();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe;
            try {
                probe = observeRequestFor(session, observationDisconnectRule("rule-1"));
            } catch (BackendError.CapabilityMissing e) {
                Assumptions.abort("the backend does not support the disconnect rule: " + e.getMessage());
                return;
            }

            ScenarioEvent.ConnectionClosed closed = probe.awaitFirst(
                            ScenarioEvent.ConnectionClosed.class,
                            c -> c.reason() == ConnectionCloseReason.FAULT,
                            observationTimeout())
                    .orElseThrow(() -> new AssertionError("no ConnectionClosed by a fault was delivered"));
            EventTrace trace = ObservationAsserts.validTrace(catchUp(probe, closed.sequence()));
            ScenarioEvent.RequestObserved request =
                    trace.request(closed.requestId().orElseThrow()).orElseThrow().request();

            assertThat(closed.connection()).as("the fault close names the connection it closed").isPresent();
            assertThat(closed.connection()).as("it is the connection the faulted request arrived on").isEqualTo(request.connection());
        }
    }

    @Test
    default void whereRequestsDoNotAdvertiseConnectionIdentityNoRequestNamesOne() {
        absence(ObservationCapabilities.REQUEST_CONNECTION, ObservationCapabilities.REQUEST_OBSERVED, ScenarioEvent.RequestObserved.class, events ->
                events.stream()
                        .filter(ScenarioEvent.RequestObserved.class::isInstance)
                        .map(ScenarioEvent.RequestObserved.class::cast)
                        .filter(r -> r.connection().isPresent())
                        .count());
    }

    @Test
    default void whereResponsesDoNotAdvertiseConnectionIdentityNoResponseNamesOne() {
        absence(ObservationCapabilities.RESPONSE_CONNECTION, ObservationCapabilities.RESPONSE_WRITTEN, ScenarioEvent.ResponseWritten.class, events ->
                events.stream()
                        .filter(ScenarioEvent.ResponseWritten.class::isInstance)
                        .map(ScenarioEvent.ResponseWritten.class::cast)
                        .filter(r -> r.connection().isPresent())
                        .count());
    }

    @Test
    default void whereClosesDoNotAdvertiseConnectionIdentityNoCloseNamesOne() {
        absence(ObservationCapabilities.CONNECTION_CLOSED_CONNECTION, ObservationCapabilities.CONNECTION_CLOSED, ScenarioEvent.ConnectionClosed.class, events ->
                events.stream()
                        .filter(ScenarioEvent.ConnectionClosed.class::isInstance)
                        .map(ScenarioEvent.ConnectionClosed.class::cast)
                        .filter(r -> r.connection().isPresent())
                        .count());
    }

    /**
     * Absent stays absent: a backend that does not advertise {@code field} reports no connection on
     * the events of {@code eventType}, whatever traffic it handles, instead of a default.
     *
     * <p>The absence is judged over the <b>completed</b> trace: the session is closed after the traffic and the observation stream is
     * consumed to its end, so no event of the stimulus can still be on its way, and what the trace holds is checked to include
     * events of the type under test, so that "none names a connection" is never true of a trace that has none of them. No connection
     * identity is needed to know the stimulus is over, which would defeat the point of a backend that has none.
     */
    private void absence(CapabilityId field, CapabilityId eventType, Class<? extends ScenarioEvent> type,
            java.util.function.ToLongFunction<List<ScenarioEvent>> named) {
        Assumptions.assumeFalse(
                createBackend().capabilities().supports(field), field + " is advertised, so the opposite promise does not apply");
        Assumptions.assumeTrue(
                createBackend().capabilities().supports(eventType), eventType + " is not advertised, so there is nothing to carry it");
        requireObservation();
        ObservationTraffic traffic = requireTraffic();

        ClusterSession session = createBackend().start(sampleSpec());
        try {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());

            runClients(session, probe, traffic);
            session.close();
            assertThat(probe.awaitEnd(observationTimeout()))
                    .as("closing the session ends the observation stream once everything recorded is delivered").isTrue();
            assertThat(probe.error()).as("the stream ended in order").isEmpty();
            List<ScenarioEvent> events = probe.events();

            assertThat(events.stream().filter(type::isInstance).count())
                    .as("the stimulus produced %s events, so the absence below is not true of an empty set", type.getSimpleName())
                    .isPositive();
            assertThat(named.applyAsLong(events))
                    .as("%s is not advertised, so no event of its type may name a connection", field)
                    .isZero();
        } finally {
            session.close();
        }
    }

    /**
     * Runs the clients one after another, waiting between them until the probe has everything the
     * previous one recorded, so a small retention is never outrun by the stimulus.
     */
    private void runClients(ClusterSession session, ObservationProbe probe, ObservationTraffic traffic) {
        for (int client = 0; client < CLIENTS; client++) {
            traffic.sendProducesFromClient(session, PRODUCES_PER_CLIENT);
            assertThat(probe.awaitSequence(traffic.lastRecordedSequence(session), observationTimeout()))
                    .as("the probe received what client %d caused", client)
                    .isTrue();
        }
    }

    private static List<ConnectionId> producesConnections(List<ScenarioEvent> events) {
        return events.stream()
                .filter(ScenarioEvent.RequestObserved.class::isInstance)
                .map(ScenarioEvent.RequestObserved.class::cast)
                .filter(r -> r.api().equals(KnownKafkaIds.PRODUCE))
                .flatMap(r -> r.connection().stream())
                .distinct()
                .toList();
    }

    /** Waits for everything the stimulus recorded, including the responses that can trail the client's receipt of them. */
    private EventTrace settle(ClusterSession session, ObservationProbe probe, ObservationTraffic traffic) {
        long boundary = traffic.lastRecordedSequence(session);
        assertThat(probe.awaitSequence(boundary, observationTimeout())).isTrue();
        int expected = CLIENTS * PRODUCES_PER_CLIENT;
        boolean advertisesResponses = createBackend().capabilities().supports(ObservationCapabilities.RESPONSE_WRITTEN);
        assertThat(probe.awaitMatching(
                        seen -> seen.stream().filter(e -> e instanceof ScenarioEvent.RequestObserved r
                                        && r.api().equals(KnownKafkaIds.PRODUCE)).count() >= expected
                                && (!advertisesResponses || seen.stream().filter(ScenarioEvent.ResponseWritten.class::isInstance).count() >= expected),
                        observationTimeout()))
                .as("the %d Produce requests of the stimulus were observed and answered", expected)
                .isTrue();
        return ObservationAsserts.validTrace(probe.events());
    }
}
