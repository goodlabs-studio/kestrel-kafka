// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Assumptions;

/**
 * What the observation contracts need from a backend's test class beyond {@link
 * BackendContractFixture}: how many events its recorder retains, how to cause events, and which
 * rules it supports.
 *
 * <p>Observation is independent of fault injection (ADR-0006), so the general contract causes
 * events with ordinary traffic when the backend supplies it, and arms rules only as a fallback
 * (and always for the event types that are about rules).
 */
public interface ObservationFixture extends BackendContractFixture {

    /**
     * How many events the backend under test retains per session. The contracts record more than
     * this to force an eviction, so a backend should configure a small retention for its contract
     * test, but at least 8: a stimulus records up to five events and the contracts keep a subscriber
     * current between stimuli. The default is the kfake adapter's 16,384.
     */
    default int observationRetention() {
        return 16_384;
    }

    /** The backend's way of handling requests and connections. Absent for a backend whose events arise only from arming. */
    default Optional<ObservationTraffic> observationTraffic() {
        return Optional.empty();
    }

    /** How long a contract waits for an event or the end of a stream before it fails. */
    default Duration observationTimeout() {
        return Duration.ofSeconds(10);
    }

    /**
     * The clock the bounds of this fixture's observation waits are measured on. The system clock for a real backend; a test of a
     * double whose time it controls returns that clock (the double's sessions report the same one, see {@link ObservationClock}),
     * so a deliberately flawed double that never records an expected event is waited out on logical time, and the real-time
     * watchdog stays a separate backstop (docs/development/test-determinism.md, section 5).
     */
    default studio.goodlabs.kafka.kestrel.application.service.TimeSource observationTimeSource() {
        return studio.goodlabs.kafka.kestrel.application.service.TimeSource.system();
    }

    /**
     * A rule that selects the ordinary Produce of {@link ObservationTraffic}, with an action the
     * backend supports. A backend whose supported action differs overrides this; the default is the
     * rule the arming contract already proves.
     */
    default FaultRule observationFaultRule(String id) {
        return ContractSamples.faultRule(id);
    }

    /** As {@link #observationFaultRule}, but a rule whose action disconnects. Override if the backend supports a different phase. */
    default FaultRule observationDisconnectRule(String id) {
        return new FaultRule(
                new RuleId(id),
                RequestSelector.of(
                        KnownKafkaIds.PRODUCE,
                        "contract-topic",
                        0,
                        new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)),
                RequestPhase.BEFORE_APPLY,
                new RuleAction.DisconnectConnection());
    }

    // --- helpers shared by the observation contracts ---

    default void assumeAdvertised(CapabilityId capability) {
        Assumptions.assumeTrue(
                createBackend().capabilities().supports(capability),
                capability + " is not advertised, so its contract does not apply");
    }

    /** An event type is read through the recorder, so advertising one means advertising observation too. */
    default void requireObservation() {
        assertThat(createBackend().capabilities().supports(CoreCapabilities.OBSERVATION))
                .as("an event type is observable only through a recorder with replay, so observation.events "
                        + "must be advertised too")
                .isTrue();
    }

    /** The event types that are about rules (armed, matched, applied) need rules to exist. */
    default void requireArming() {
        assertThat(createBackend().capabilities().supports(CoreCapabilities.FAULT_ARMING))
                .as("events about rules arise only from armed rules, so a backend advertising them must "
                        + "advertise fault.arming")
                .isTrue();
    }

    default ObservationTraffic requireTraffic() {
        return observationTraffic()
                .orElseThrow(() -> new AssertionError("the backend advertises an event type that arises from "
                        + "requests but its test class supplies no ObservationTraffic to prove it"));
    }

    /**
     * Causes one step of events: ordinary traffic when the backend supplies it, otherwise one more
     * armed rule. Returns the sequence of the last event the step recorded, which is the step's
     * completion boundary. Fails when the backend can do neither, because then nothing can show it
     * records.
     */
    default long produceOne(ClusterSession session, int step) {
        if (observationTraffic().isPresent()) {
            ObservationTraffic traffic = observationTraffic().get();
            traffic.sendRequest(session);
            return traffic.lastRecordedSequence(session);
        }
        if (session.runtimeCapabilities().supports(CoreCapabilities.FAULT_ARMING)) {
            // Arming records exactly one event, RuleArmed, and returns its sequence.
            return session.faults()
                    .arm(observationFaultRule("stimulus-" + step))
                    .replayCursor()
                    .orElseThrow(() -> new AssertionError("observation is negotiated, so arm must return a cursor"));
        }
        throw new AssertionError("the backend advertises observation but supplies no ObservationTraffic and "
                + "does not advertise fault.arming, so nothing can cause an event");
    }

    /**
     * Causes steps of events until {@code witness} has received at least {@code atLeast} more. After
     * each step the witness is waited for up to that step's completion boundary (the last sequence it
     * recorded), so the witness is demonstrably current before the next step and is never itself the
     * subscriber that falls behind. Delivery may be asynchronous; no timing is assumed, and silence
     * is never taken as completion.
     *
     * @return the sequence of the last event recorded, which the witness has received
     */
    default long stimulate(ClusterSession session, ObservationProbe witness, int atLeast) {
        int target = witness.events().size() + atLeast;
        long boundary = witness.lastSequence();
        int step = 0;
        while (witness.events().size() < target) {
            long next = produceOne(session, step++);
            assertThat(next).as("a stimulus must record an event").isGreaterThan(boundary);
            boundary = next;
            assertThat(witness.awaitSequence(boundary, observationTimeout()))
                    .as("the witness must receive everything up to the step's last event (%d)", boundary)
                    .isTrue();
            assertThat(witness.error()).as("the witness subscriber is kept current, so it must not fail").isEmpty();
        }
        return boundary;
    }

    /**
     * Waits until {@code probe} has received an event with at least {@code sequence} and returns what it has up to it: an event
     * after the boundary is not part of what the boundary covers, so a caller that compares or counts does so over the same events
     * whatever trailed in behind it.
     */
    default List<ScenarioEvent> catchUp(ObservationProbe probe, long sequence) {
        assertThat(probe.awaitSequence(sequence, observationTimeout()))
                .as("the subscriber must receive everything up to sequence %d", sequence)
                .isTrue();
        return probe.events().stream().filter(e -> e.sequence() <= sequence).toList();
    }

    /**
     * Arms {@code rule}, subscribes from the cursor that arming returned (so nothing it causes can
     * be missed), sends one matching request, and returns the probe to inspect.
     */
    default ObservationProbe observeRequestFor(ClusterSession session, FaultRule rule) {
        ObservationTraffic traffic = requireTraffic();
        ArmedRule armed = session.faults().arm(rule);
        assertThat(armed.replayCursor()).as("observation is negotiated, so arm returns a cursor").isPresent();
        ObservationProbe probe =
                ObservationProbe.subscribe(session, ReplayPosition.from(armed.replayCursor().getAsLong()));
        traffic.sendMatchingRequest(session, rule);
        return probe;
    }
}
