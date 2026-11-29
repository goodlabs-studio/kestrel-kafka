// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.event;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * One observed request with everything the trace relates to it by {@code requestId}: the rules that
 * matched it, the faults applied to it, the response written for it and the connections its fault
 * closed. The relation is identity and cause only; it says nothing about how this request was
 * ordered against another one.
 *
 * <p>{@code traceComplete} is whether the trace this was read from had ended. It decides what can be
 * said about a request with no response, see {@link #neverAnswered()}.
 */
public record RequestView(
        ScenarioEvent.RequestObserved request,
        List<ScenarioEvent.RuleMatched> matches,
        List<ScenarioEvent.FaultApplied> faults,
        Optional<ScenarioEvent.ResponseWritten> response,
        List<ScenarioEvent.ConnectionClosed> closes,
        Optional<ScenarioEvent.RequestHoldResolved> holdResolution,
        Optional<ScenarioEvent.ResponseWithheld> withheld,
        Optional<ScenarioEvent.ResponseReleased> released,
        boolean traceComplete) {

    public RequestView {
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(response, "response");
        Objects.requireNonNull(holdResolution, "holdResolution");
        Objects.requireNonNull(withheld, "withheld");
        Objects.requireNonNull(released, "released");
        matches = List.copyOf(matches);
        faults = List.copyOf(faults);
        closes = List.copyOf(closes);
    }

    /**
     * Whether a response has been written for the request in this trace. {@code false} is not "never
     * answered": see {@link #neverAnswered()}.
     */
    public boolean answered() {
        return response.isPresent();
    }

    /**
     * Whether the request was never answered: {@code false} once it was, {@code true} when no
     * response can come any more, and empty when one still can. No response can come after the stream
     * ended ({@code traceComplete}) or after the request's own connection was closed by a fault that
     * the trace ties to it; a request that is merely unanswered in a live prefix is undecided, and a
     * negative assertion about it must say so instead of passing. It is also empty for a request marked
     * {@code responseAttributionUnknown}, on a completed trace too: the backend could not tell which
     * response was its own.
     */
    public Optional<Boolean> neverAnswered() {
        if (answered()) {
            return Optional.of(false);
        }
        if (request.responseAttributionUnknown()) {
            // The backend said it could not tie any response to this request, so none being recorded
            // says nothing, even after the stream ended.
            return Optional.empty();
        }
        boolean discarded = holdResolution.map(r -> r.state() == HoldState.DISCARDED).orElse(false);
        boolean dropped = released.map(r -> r.state() == HoldState.DISCARDED).orElse(false);
        // A retained response whose write ended without being written (the peer had closed, or the socket failed) is recorded
        // when the attempt ended: nothing more will be written, so it is as positive as a drop.
        boolean notDelivered = released
                .flatMap(ScenarioEvent.ResponseReleased::delivery)
                .map(d -> !d.claimsWrite())
                .orElse(false);
        if (discarded || dropped || notDelivered) {
            // Positive evidence: the backend recorded that the request was dropped before it was processed, or
            // that its response was dropped or never written, so no response can come, whatever the trace has not shown yet.
            return Optional.of(true);
        }
        return traceComplete || !closes.isEmpty() ? Optional.of(true) : Optional.empty();
    }

    /** Whether any part of what this request reported was cut to fit the event size bound. */
    public boolean truncated() {
        return request.partitionsTruncated()
                || request.producer().map(ProducerIdentity::batchesTruncated).orElse(false)
                || response.flatMap(ScenarioEvent.ResponseWritten::errors)
                        .map(ResponseErrors::entitiesTruncated)
                        .orElse(false);
    }
}
