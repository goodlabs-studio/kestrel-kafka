package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import java.time.Duration;
import java.util.Optional;
import org.junit.jupiter.api.Assumptions;

/**
 * What the observation contracts need from a backend's test class beyond {@link
 * BackendContractFixture}: how many events its recorder retains, and (for event types that arise
 * from requests) a way to produce traffic.
 */
public interface ObservationFixture extends BackendContractFixture {

    /**
     * How many events the backend under test retains per session. The contracts record one more
     * than this to force an eviction, so a backend should configure a small retention for its
     * contract test; the default is the kfake adapter's 16,384.
     */
    default int observationRetention() {
        return 16_384;
    }

    /** The backend's way of handling a request. Absent for a backend whose events arise only from arming. */
    default Optional<ObservationTraffic> observationTraffic() {
        return Optional.empty();
    }

    /** How long a contract waits for an event or the end of a stream before it fails. */
    default Duration observationTimeout() {
        return Duration.ofSeconds(10);
    }

    // --- helpers shared by the observation contracts ---

    default void assumeAdvertised(CapabilityId capability) {
        Assumptions.assumeTrue(
                createBackend().capabilities().supports(capability),
                capability + " is not advertised, so its contract does not apply");
    }

    /**
     * The observation contracts produce events by arming rules (an event that needs no traffic). A
     * backend that advertises observation but not arming gives them nothing to drive, and silently
     * skipping would let it advertise observation unproven, so this fails instead.
     */
    default void requireArming() {
        assertThat(createBackend().capabilities().supports(CoreCapabilities.FAULT_ARMING))
                .as("the observation contracts drive the recorder by arming rules, so a backend advertising "
                        + "observation must advertise fault.arming, or this contract needs another driver")
                .isTrue();
    }

    default ObservationTraffic requireTraffic() {
        return observationTraffic()
                .orElseThrow(() -> new AssertionError("the backend advertises an event type that arises from "
                        + "requests but its test class supplies no ObservationTraffic to prove it"));
    }

    /** Arms {@code count} distinct rules (the same kind the arming contract proves), so that exactly that many events are recorded. */
    default long armRules(ClusterSession session, String prefix, int count) {
        long last = 0;
        for (int i = 0; i < count; i++) {
            ArmedRule armed = session.faults().arm(rule(prefix + i, RuleAction.ReturnError.class));
            last = armed.replayCursor().orElse(last);
        }
        return last;
    }

    /** A rule for the Produce this fixture's traffic sends, with the given action kind. */
    default FaultRule rule(String id, Class<? extends RuleAction> action) {
        RuleAction chosen;
        RequestPhase phase = RequestPhase.BEFORE_APPLY;
        if (action == RuleAction.ReturnError.class) {
            chosen = new RuleAction.ReturnError(KnownKafkaIds.REQUEST_TIMED_OUT);
        } else if (action == RuleAction.DisconnectConnection.class) {
            chosen = new RuleAction.DisconnectConnection();
        } else {
            chosen = new RuleAction.Observe();
        }
        return new FaultRule(
                new RuleId(id),
                RequestSelector.of(
                        KnownKafkaIds.PRODUCE,
                        "contract-topic",
                        0,
                        new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)),
                phase,
                chosen);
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
                ObservationProbe.subscribe(session, studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition.from(armed.replayCursor().getAsLong()));
        traffic.sendMatchingRequest(session, rule);
        return probe;
    }
}
