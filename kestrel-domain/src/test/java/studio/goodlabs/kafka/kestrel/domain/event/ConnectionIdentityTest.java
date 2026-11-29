// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import org.junit.jupiter.api.Test;

/**
 * Connection identity (ADR-0006, #120): an opaque, session-scoped id carried on requests, responses
 * and closes, absent where the backend cannot say, never defaulted.
 */
class ConnectionIdentityTest {

    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");
    private static final ConnectionId A = new ConnectionId("conn-1");
    private static final ConnectionId B = new ConnectionId("conn-2");

    private static EventId id(long seq) {
        return new EventId("evt-" + seq);
    }

    private static ScenarioEvent.RequestObserved request(long seq, String request, Optional<ConnectionId> conn, boolean unknown) {
        return new ScenarioEvent.RequestObserved(
                id(seq), seq, NOW, new RequestId(request), KnownKafkaIds.PRODUCE, (short) 9, 0, List.of(), false,
                Optional.empty(), Optional.empty(), Optional.empty(), OptionalInt.empty(), unknown, conn, Optional.empty());
    }

    private static ScenarioEvent.ResponseWritten response(long seq, String request, long cause, Optional<ConnectionId> conn) {
        return new ScenarioEvent.ResponseWritten(
                id(seq), seq, NOW, new RequestId(request), Optional.empty(), Optional.empty(), OptionalInt.empty(),
                conn, Optional.of(id(cause)));
    }

    private static ScenarioEvent.ConnectionClosed closed(long seq, ConnectionId conn) {
        return new ScenarioEvent.ConnectionClosed(
                id(seq), seq, NOW, ConnectionCloseReason.PEER, Optional.empty(), Optional.of(conn), Optional.empty());
    }

    @Test
    void theExistingConstructorsStillBuildEventsWithoutAConnection() {
        ScenarioEvent.RequestObserved r = new ScenarioEvent.RequestObserved(
                id(1), 1, NOW, new RequestId("r"), KnownKafkaIds.PRODUCE, (short) 9, 0, List.of(), false, Optional.empty());
        ScenarioEvent.ResponseWritten w = new ScenarioEvent.ResponseWritten(
                id(2), 2, NOW, new RequestId("r"), Optional.empty(), Optional.of(id(1)));
        ScenarioEvent.ConnectionClosed c = new ScenarioEvent.ConnectionClosed(
                id(3), 3, NOW, ConnectionCloseReason.PEER, Optional.empty(), Optional.empty());

        assertThat(r.connection()).isEmpty();
        assertThat(w.connection()).isEmpty();
        assertThat(c.connection()).isEmpty();
    }

    @Test
    void aConnectionIdIsOpaqueAndNeverBlank() {
        assertThatThrownBy(() -> new ConnectionId(" ")).isInstanceOf(IllegalArgumentException.class);
        assertThat(A.toString()).isEqualTo("conn-1");
    }

    @Test
    void aRequestMarkedUnattributedCannotNameAConnection() {
        assertThatThrownBy(() -> request(1, "r", Optional.of(A), true))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("responseAttributionUnknown");
        assertThat(request(1, "r", Optional.empty(), true).connection()).isEmpty();
    }

    @Test
    void aFilterTellsConnectionsApartAndNeverTakesAnAbsentOneForAMismatch() {
        EventTrace trace = EventTrace.snapshot(List.of(
                request(1, "r1", Optional.of(A), false),
                request(2, "r2", Optional.of(B), false),
                request(3, "r3", Optional.empty(), true)));

        RequestFilter onA = RequestFilter.any().connection(A);

        assertThat(trace.requests(onA)).extracting(v -> v.request().requestId().value()).containsExactly("r1");
        assertThat(trace.undecidable(onA)).extracting(v -> v.request().requestId().value()).containsExactly("r3");
        assertThat(trace.requests(RequestFilter.any().connection(new ConnectionId("other")))).isEmpty();
    }

    @Test
    void aResponseFilterUsesTheConnectionThreeValued() {
        EventTrace trace = EventTrace.snapshot(List.of(
                request(1, "r1", Optional.of(A), false), response(2, "r1", 1, Optional.of(A)),
                request(3, "r2", Optional.of(B), false), response(4, "r2", 3, Optional.empty())));

        assertThat(trace.responses(ResponseFilter.any().connection(A))).hasSize(1);
        assertThat(trace.responses(ResponseFilter.any().connection(B))).isEmpty();
        assertThat(trace.undecidableResponses(ResponseFilter.any().connection(B))).hasSize(1);
    }

    @Test
    void aResponseOnAnotherConnectionThanItsRequestIsRefused() {
        assertThatThrownBy(() -> EventTrace.snapshot(List.of(
                        request(1, "r1", Optional.of(A), false), response(2, "r1", 1, Optional.of(B)))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("connection");
    }

    @Test
    void aResponseNamingAConnectionForARequestThatHasNoneIsRefused() {
        assertThatThrownBy(() -> EventTrace.snapshot(List.of(
                        request(1, "r1", Optional.empty(), false), response(2, "r1", 1, Optional.of(A)))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("connection");
    }

    @Test
    void aConnectionClosesOnceAndTheTraceSaysSo() {
        EventTrace trace = EventTrace.snapshot(List.of(request(1, "r1", Optional.of(A), false), closed(2, A), closed(3, B)));

        assertThat(trace.closesOf(A)).hasSize(1);
        assertThat(trace.closesOf(B)).hasSize(1);
        assertThatThrownBy(() -> EventTrace.snapshot(List.of(closed(1, A), closed(2, A))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("closed twice");
    }

    @Test
    void aFaultCloseOfARequestOnAnotherConnectionIsRefused() {
        ScenarioEvent.RuleMatched matched = new ScenarioEvent.RuleMatched(
                id(2), 2, NOW, new RuleId("r"), new RequestId("r1"), "s", Optional.of(id(1)));
        ScenarioEvent.FaultApplied applied = new ScenarioEvent.FaultApplied(
                id(3), 3, NOW, new RuleId("r"), new RequestId("r1"), RequestPhase.BEFORE_APPLY, "x", Optional.of(id(2)));
        ScenarioEvent.ConnectionClosed wrong = new ScenarioEvent.ConnectionClosed(
                id(4), 4, NOW, ConnectionCloseReason.FAULT, Optional.of(new RequestId("r1")), Optional.of(B), Optional.of(id(3)));

        assertThatThrownBy(() -> EventTrace.snapshot(List.of(request(1, "r1", Optional.of(A), false), matched, applied, wrong)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("connection");
    }

    @Test
    void theTypedFieldsHaveCapabilitiesOfTheirOwn() {
        assertThat(ObservationCapabilities.REQUEST_CONNECTION.value())
                .isEqualTo("observation.field.request-observed.connection");
        assertThat(ObservationCapabilities.RESPONSE_CONNECTION.value())
                .isEqualTo("observation.field.response-written.connection");
        assertThat(ObservationCapabilities.CONNECTION_CLOSED_CONNECTION.value())
                .isEqualTo("observation.field.connection-closed.connection");
    }
}
