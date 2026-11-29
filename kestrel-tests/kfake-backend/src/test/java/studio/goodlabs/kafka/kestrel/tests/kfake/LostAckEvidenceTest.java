// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionId;
import studio.goodlabs.kafka.kestrel.domain.event.EventId;
import studio.goodlabs.kafka.kestrel.domain.event.HoldCause;
import studio.goodlabs.kafka.kestrel.domain.event.HoldId;
import studio.goodlabs.kafka.kestrel.domain.event.HoldState;
import studio.goodlabs.kafka.kestrel.domain.event.PartitionReference;
import studio.goodlabs.kafka.kestrel.domain.event.ProducerIdentity;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.event.TopicReference;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;

/**
 * The correlation rules behind the primary conformance claim, on traces made by hand: a response is "never written" only when the
 * hold of <em>the first Produce</em> was caused by the fault that named it and reached the terminal state {@code DISCARDED}. Each
 * control changes one link of an otherwise good chain. Nothing here needs Docker.
 */
class LostAckEvidenceTest {

    private static final RuleId RULE = new RuleId("lost-ack");
    private static final PartitionReference PARTITION = new PartitionReference(new TopicReference.Resolved("t"), 0);

    private long sequence;

    private EventId id(String name) {
        return new EventId(name);
    }

    private ScenarioEvent.RequestObserved produce(String request, long producerId, int baseSequence) {
        ProducerIdentity identity = new ProducerIdentity(producerId, (short) 0, Optional.empty(),
                List.of(new ProducerIdentity.ProducedBatch(PARTITION, baseSequence)), false);
        return new ScenarioEvent.RequestObserved(id("obs-" + request), ++sequence, Instant.EPOCH, new RequestId(request),
                KnownKafkaIds.PRODUCE, (short) 9, 1, List.of(PARTITION), false, Optional.of(identity), Optional.empty(), Optional.empty(),
                OptionalInt.of(100), false, Optional.of(new ConnectionId("conn-1")), OptionalInt.of(-1),
                studio.goodlabs.kafka.kestrel.domain.event.RequestDetails.NONE, Optional.empty());
    }

    private ScenarioEvent.FaultApplied fault(String request, String eventId, RequestPhase phase) {
        return new ScenarioEvent.FaultApplied(id(eventId), ++sequence, Instant.EPOCH, RULE, new RequestId(request), phase,
                "withhold-response", Optional.of(id("match-" + request)), OptionalLong.of(1));
    }

    private ScenarioEvent.ResponseWithheld withheld(String request, String eventId, String causedBy) {
        return new ScenarioEvent.ResponseWithheld(id(eventId), ++sequence, Instant.EPOCH, new HoldId("hold-" + request), RULE,
                new RequestId(request), Optional.of(id(causedBy)), OptionalLong.of(1));
    }

    private ScenarioEvent.ResponseReleased released(String request, String causedBy, HoldState state) {
        HoldCause cause = state == HoldState.DISCARDED ? HoldCause.CONNECTION_LOST : HoldCause.RELEASE_REQUESTED;
        return new ScenarioEvent.ResponseReleased(id("rel-" + request), ++sequence, Instant.EPOCH, new HoldId("hold-" + request),
                new RequestId(request), state, cause, Optional.of(id(causedBy)), Optional.empty());
    }

    private ScenarioEvent.ResponseWritten written(String request, String causedBy) {
        return new ScenarioEvent.ResponseWritten(id("wr-" + request), ++sequence, Instant.EPOCH, new RequestId(request),
                Optional.empty(), Optional.empty(), OptionalInt.of(10), Optional.of(new ConnectionId("conn-2")), Optional.of(id(causedBy)));
    }

    /** The good chain: the first Produce is held and discarded, and its retry, with the same identity, is answered. */
    private List<ScenarioEvent> good() {
        List<ScenarioEvent> events = new ArrayList<>();
        events.add(produce("r1", 7, 0));
        events.add(fault("r1", "fault-r1", RequestPhase.BEFORE_SEND));
        events.add(withheld("r1", "withheld-r1", "fault-r1"));
        events.add(released("r1", "withheld-r1", HoldState.DISCARDED));
        events.add(produce("r2", 7, 0));
        events.add(written("r2", "obs-r2"));
        return events;
    }

    @Test
    void aChainWhoseHoldWasDiscardedAndWhoseRetryWasAnsweredEstablishesEverything() {
        LostAckEvidence.Result result = LostAckEvidence.of(good());

        assertThat(result.idempotentProducerObserved()).isTrue();
        assertThat(result.responseWithheld()).isTrue();
        assertThat(result.withheldNeverWritten()).isTrue();
        assertThat(result.retried()).isTrue();
        assertThat(result.retrySameIdentity()).isTrue();
    }

    @Test
    void aHoldStillUnresolvedAtTheEndOfTheTraceIsNotAResponseThatWasNeverWritten() {
        List<ScenarioEvent> events = good();
        events.removeIf(e -> e instanceof ScenarioEvent.ResponseReleased);

        LostAckEvidence.Result result = LostAckEvidence.of(events);

        assertThat(result.responseWithheld()).as("it was withheld").isTrue();
        assertThat(result.withheldNeverWritten()).as("but nothing says it will never be delivered: it may still be released").isFalse();
    }

    @Test
    void aResponseThatWasReleasedAndDeliveredIsNotNeverWritten() {
        List<ScenarioEvent> events = good();
        events.removeIf(e -> e instanceof ScenarioEvent.ResponseReleased);
        events.add(3, released("r1", "withheld-r1", HoldState.RELEASED));
        events.add(4, written("r1", "fault-r1"));

        assertThat(LostAckEvidence.of(events).withheldNeverWritten()).isFalse();
    }

    @Test
    void aHoldThatWasReleasedIsNotADiscardEvenWithNoResponseRecordedYet() {
        List<ScenarioEvent> events = good();
        events.removeIf(e -> e instanceof ScenarioEvent.ResponseReleased);
        events.add(3, released("r1", "withheld-r1", HoldState.RELEASED));

        assertThat(LostAckEvidence.of(events).withheldNeverWritten())
                .as("released is about to be written: only a discard is terminal suppression").isFalse();
    }

    @Test
    void aHoldAttributedToAnotherRequestDoesNotStandForTheFirstProduce() {
        List<ScenarioEvent> events = new ArrayList<>();
        events.add(produce("r1", 7, 0));
        events.add(produce("r2", 7, 0));
        events.add(fault("r2", "fault-r2", RequestPhase.BEFORE_SEND));
        events.add(withheld("r2", "withheld-r2", "fault-r2"));
        events.add(released("r2", "withheld-r2", HoldState.DISCARDED));
        events.add(written("r1", "obs-r1"));

        LostAckEvidence.Result result = LostAckEvidence.of(events);

        assertThat(result.responseWithheld()).as("the first Produce was never held").isFalse();
        assertThat(result.withheldNeverWritten()).isFalse();
    }

    @Test
    void aHoldWhoseCauseIsNotTheFaultThatNamedTheRequestIsNotTheHoldOfThatFault() {
        List<ScenarioEvent> events = good();
        events.set(2, withheld("r1", "withheld-r1", "some-other-fault"));

        assertThat(LostAckEvidence.of(events).responseWithheld()).isFalse();
        assertThat(LostAckEvidence.of(events).withheldNeverWritten()).isFalse();
    }

    @Test
    void aFaultAtAnotherPhaseDoesNotEstablishAWithheldResponse() {
        List<ScenarioEvent> events = good();
        events.set(1, fault("r1", "fault-r1", RequestPhase.BEFORE_APPLY));

        assertThat(LostAckEvidence.of(events).responseWithheld()).isFalse();
    }

    @Test
    void aRetryThatWasNeverAnsweredOrCameFromAnotherProducerIsNotTheRecovery() {
        List<ScenarioEvent> unanswered = good();
        unanswered.removeIf(e -> e instanceof ScenarioEvent.ResponseWritten);
        assertThat(LostAckEvidence.of(unanswered).retried()).as("no response of its own").isFalse();

        List<ScenarioEvent> other = good();
        other.set(4, produce("r2", 99, 0));
        LostAckEvidence.Result result = LostAckEvidence.of(other);
        assertThat(result.retried()).as("another producer's request is not this producer's retry").isFalse();
        assertThat(result.retrySameIdentity()).isFalse();
    }
}
