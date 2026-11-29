// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.util.List;
import java.util.Optional;
import studio.goodlabs.kafka.kestrel.domain.event.HoldState;
import studio.goodlabs.kafka.kestrel.domain.event.ProducerIdentity;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;

/**
 * What the events of a lost-acknowledgment run establish, correlated by identity and cause, never by presence alone. The claim is
 * about <em>the first Produce</em>, the request whose retry is then checked:
 *
 * <ol>
 *   <li>a {@code FaultApplied} at {@code BEFORE_SEND} names that request;
 *   <li>a {@code ResponseWithheld} for that request is caused by that fault;
 *   <li>a {@code ResponseReleased} for that request is caused by that hold and is {@code DISCARDED}: the response was dropped and
 *       will never be written, which is a terminal state and not the absence of a later event;
 *   <li>no {@code ResponseWritten} exists for that request;
 *   <li>a later Produce with the same producer id, epoch and batches was answered by a {@code ResponseWritten} of its own.
 * </ol>
 *
 * A hold still unresolved at the end of the trace, a response that was released and delivered, a hold attributed to another
 * request and a chain whose causes do not link are each not "never written".
 */
final class LostAckEvidence {

    /** What was established; every field is false when the trace does not show it. */
    record Result(
            boolean idempotentProducerObserved,
            boolean responseWithheld,
            boolean withheldNeverWritten,
            boolean retried,
            boolean retrySameIdentity) {}

    private LostAckEvidence() {}

    static Result of(List<ScenarioEvent> events) {
        List<ScenarioEvent.RequestObserved> produces = events.stream()
                .filter(e -> e instanceof ScenarioEvent.RequestObserved)
                .map(e -> (ScenarioEvent.RequestObserved) e)
                .filter(r -> r.api().equals(KnownKafkaIds.PRODUCE))
                .toList();
        if (produces.isEmpty()) {
            return new Result(false, false, false, false, false);
        }
        ScenarioEvent.RequestObserved original = produces.get(0);
        Optional<ProducerIdentity> identity = original.producer();
        boolean idempotent = identity.map(ProducerIdentity::declared).orElse(false);

        Optional<ScenarioEvent.FaultApplied> applied = events.stream()
                .filter(e -> e instanceof ScenarioEvent.FaultApplied).map(e -> (ScenarioEvent.FaultApplied) e)
                .filter(f -> f.requestId().equals(original.requestId()) && f.phase() == RequestPhase.BEFORE_SEND)
                .findFirst();
        Optional<ScenarioEvent.ResponseWithheld> withheld = applied.flatMap(fault -> events.stream()
                .filter(e -> e instanceof ScenarioEvent.ResponseWithheld).map(e -> (ScenarioEvent.ResponseWithheld) e)
                .filter(w -> w.requestId().equals(original.requestId()) && w.causedBy().equals(Optional.of(fault.eventId())))
                .findFirst());
        Optional<ScenarioEvent.ResponseReleased> released = withheld.flatMap(hold -> events.stream()
                .filter(e -> e instanceof ScenarioEvent.ResponseReleased).map(e -> (ScenarioEvent.ResponseReleased) e)
                .filter(r -> r.requestId().equals(original.requestId()) && r.holdId().equals(hold.holdId())
                        && r.causedBy().equals(Optional.of(hold.eventId())))
                .findFirst());
        boolean discarded = released.map(r -> r.state() == HoldState.DISCARDED).orElse(false);
        boolean written = events.stream().anyMatch(e -> e instanceof ScenarioEvent.ResponseWritten w
                && w.requestId().equals(original.requestId()));
        boolean neverWritten = withheld.isPresent() && discarded && !written;

        boolean retried = false;
        boolean sameIdentity = false;
        for (ScenarioEvent.RequestObserved candidate : produces.stream().skip(1).toList()) {
            boolean answered = events.stream().anyMatch(e -> e instanceof ScenarioEvent.ResponseWritten w
                    && w.requestId().equals(candidate.requestId()));
            if (answered && candidate.producer().isPresent() && identity.isPresent()) {
                ProducerIdentity retry = candidate.producer().get();
                ProducerIdentity first = identity.get();
                if (retry.declared() && retry.producerId() == first.producerId() && retry.producerEpoch() == first.producerEpoch()
                        && retry.batches().equals(first.batches())) {
                    retried = true;
                    sameIdentity = true;
                    break;
                }
            }
        }
        return new Result(idempotent, withheld.isPresent(), neverWritten, retried, sameIdentity);
    }
}
