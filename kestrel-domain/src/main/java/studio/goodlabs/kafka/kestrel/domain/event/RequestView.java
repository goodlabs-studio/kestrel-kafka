package studio.goodlabs.kafka.kestrel.domain.event;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * One observed request with everything the trace relates to it by {@code requestId}: the rules that
 * matched it, the faults applied to it, the response written for it and the connections its fault
 * closed. The relation is identity and cause only; it says nothing about how this request was
 * ordered against another one.
 */
public record RequestView(
        ScenarioEvent.RequestObserved request,
        List<ScenarioEvent.RuleMatched> matches,
        List<ScenarioEvent.FaultApplied> faults,
        Optional<ScenarioEvent.ResponseWritten> response,
        List<ScenarioEvent.ConnectionClosed> closes) {

    public RequestView {
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(response, "response");
        matches = List.copyOf(matches);
        faults = List.copyOf(faults);
        closes = List.copyOf(closes);
    }

    /**
     * Whether a response was written for the request. {@code false} is not "never answered": a
     * response can still be in flight when the trace ends, so only a trace the backend completed
     * can support "this request got no response".
     */
    public boolean answered() {
        return response.isPresent();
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
