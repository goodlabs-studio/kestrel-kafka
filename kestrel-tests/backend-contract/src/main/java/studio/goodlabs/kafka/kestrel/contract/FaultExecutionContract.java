package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultCapabilities;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;

/**
 * Proves every qualified fault capability the backend advertises
 * ({@code fault.<phase>.error.<api>.<error>}, {@code fault.<phase>.disconnect.<api>},
 * {@code fault.observe.<api>}; see {@link FaultCapabilities}). For each one it builds the rule the id
 * names, arms it, sends the request it selects, and checks what the id promises:
 *
 * <ul>
 *   <li>an error: the client is told that error code, and the backend records the fault as applied
 *       at that phase, caused by the rule's match;
 *   <li>a disconnect: the client's connection is lost, and the fault is recorded;
 *   <li>observe: nothing is applied (the client is acknowledged) and the match is recorded.
 * </ul>
 *
 * <p>The rule fires once, so a second request is acknowledged: a rule that kept firing would be a
 * different promise. An id the contract cannot build a rule from fails: it is advertised and cannot
 * be shown to work, which is exactly what the honesty check is for.
 *
 * <p>The backend's test class supplies {@link ObservationTraffic#produce}. Only Produce (API 0) is
 * driven so far, so a fault id for another API fails until its traffic exists.
 */
public interface FaultExecutionContract extends ObservationFixture {

    Pattern ERROR = Pattern.compile("fault\\.([a-z-]+)\\.error\\.api-(\\d+)\\.code-(neg)?(\\d+)");
    /** A lost connection: an orderly close ({@code disconnect}) or a TCP reset ({@code reset}, D2-03). */
    Pattern DISCONNECT = Pattern.compile("fault\\.([a-z-]+)\\.(disconnect|reset)\\.api-(\\d+)");
    Pattern OBSERVE = Pattern.compile("fault\\.observe\\.api-(\\d+)");

    /** Whether {@code capability} is a member of the qualified fault family. */
    static boolean isFaultExecutionId(CapabilityId capability) {
        String id = capability.value();
        return id.startsWith("fault.") && !id.equals(CoreCapabilities.FAULT_ARMING.value());
    }

    private static RequestPhase phase(String kebab) {
        for (RequestPhase phase : RequestPhase.values()) {
            if (phase.name().toLowerCase(Locale.ROOT).replace('_', '-').equals(kebab)) {
                return phase;
            }
        }
        throw new AssertionError(kebab + " is not a request phase, so the capability cannot be proven");
    }

    private static FaultRule rule(String ruleId, RequestPhase phase, int api, RuleAction action) {
        return new FaultRule(
                new RuleId(ruleId),
                RequestSelector.of(
                        new KafkaApiKey((short) api),
                        "contract-topic",
                        0,
                        new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)),
                phase,
                action);
    }

    /** The rule an advertised id names, or a failure if it cannot be built. */
    static FaultRule ruleFor(CapabilityId capability) {
        String id = capability.value();
        Matcher error = ERROR.matcher(id);
        if (error.matches()) {
            int code = (error.group(3) == null ? 1 : -1) * Integer.parseInt(error.group(4));
            return rule("exec-" + id, phase(error.group(1)), Integer.parseInt(error.group(2)),
                    new RuleAction.ReturnError(new KafkaErrorCode((short) code)));
        }
        Matcher disconnect = DISCONNECT.matcher(id);
        if (disconnect.matches()) {
            return rule("exec-" + id, phase(disconnect.group(1)), Integer.parseInt(disconnect.group(3)),
                    disconnect.group(2).equals("reset")
                            ? new RuleAction.ResetConnection()
                            : new RuleAction.DisconnectConnection());
        }
        Matcher observe = OBSERVE.matcher(id);
        if (observe.matches()) {
            return rule("exec-" + id, RequestPhase.BEFORE_APPLY, Integer.parseInt(observe.group(1)),
                    new RuleAction.Observe());
        }
        throw new AssertionError("the fault capability " + id + " has a form this contract cannot build a rule from");
    }

    private List<CapabilityId> advertisedFaultIds() {
        return createBackend().capabilities().supported().stream()
                .filter(FaultExecutionContract::isFaultExecutionId)
                // The faults of OffsetCommit are proven by their own contract, which drives that API.
                .filter(id -> !OffsetCommitFaultContract.isOffsetCommitId(id))
                // Likewise FindCoordinator: proven by driving a client that looks up a coordinator.
                .filter(id -> !CoordinatorDiscoveryFaultContract.isFindCoordinatorId(id))
                .filter(id -> !OffsetFetchFaultContract.isOffsetFetchId(id))
                .filter(id -> !ListOffsetsFaultContract.isListOffsetsId(id))
                .filter(id -> !HeartbeatFaultContract.isHeartbeatId(id))
                .filter(id -> !GroupJoinFaultContract.isGroupJoinId(id))
                .filter(id -> !InitProducerIdFaultContract.isInitProducerIdId(id))
                .filter(id -> !TransactionFaultContract.isTransactionId(id))
                // The loss of an EndTxn acknowledgment is proven by driving a transaction to its commit.
                .filter(id -> !TransactionAmbiguityContract.isEndTxnAfterApplyId(id))
                .filter(id -> !FetchFaultContract.isFetchId(id))
                // Holds are proven by the hold contract: a hold is resolved by a release, not answered or disconnected.
                .filter(id -> !HoldContract.isHoldId(id))
                // A connection rule acts on a connection, not a request: its own contract drives it.
                .filter(id -> !ConnectionFaultContract.isConnectionFaultId(id))
                .sorted(Comparator.comparing(CapabilityId::value))
                .toList();
    }

    @Test
    default void everyAdvertisedFaultCapabilityIsHonored() {
        List<CapabilityId> advertised = advertisedFaultIds();
        Assumptions.assumeFalse(advertised.isEmpty(), "no fault capability is advertised");
        requireObservation();
        requireArming();

        for (CapabilityId capability : advertised) {
            FaultRule rule = ruleFor(capability);
            assertThat(FaultCapabilities.required(rule))
                    .as("the rule built for %s must need that capability, or the contract proves something else", capability)
                    .contains(capability);
            try (ClusterSession session = createBackend().start(sampleSpec())) {
                ObservationTraffic traffic = requireTraffic();
                ArmedRule armed = session.faults().arm(rule);
                long cursor = armed.replayCursor().getAsLong();
                ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.from(cursor));

                ObservationTraffic.ProduceResult first = traffic.produce(session);
                long boundary = traffic.lastRecordedSequence(session);
                assertThat(probe.awaitEvents((int) (boundary - cursor + 1), observationTimeout()))
                        .as("%s: the events of the request are delivered", capability)
                        .isTrue();
                ObservationTraffic.ProduceResult second = traffic.produce(session);

                String id = capability.value();
                if (rule.action() instanceof RuleAction.ReturnError error) {
                    assertThat(first.errorCode()).as("%s: what the client was told", id).hasValue(error.error().value());
                    assertFaultRecorded(probe, rule, id);
                } else if (rule.action() instanceof RuleAction.DisconnectConnection
                        || rule.action() instanceof RuleAction.ResetConnection) {
                    assertThat(first.connectionLost()).as("%s: the client's connection is lost", id).isTrue();
                    assertFaultRecorded(probe, rule, id);
                } else {
                    assertThat(first.acknowledged()).as("%s: observing applies nothing", id).isTrue();
                    assertThat(probe.events())
                            .as("%s: the match is recorded and nothing is applied", id)
                            .anyMatch(e -> e instanceof ScenarioEvent.RuleMatched m && m.ruleId().equals(rule.id()))
                            .noneMatch(e -> e instanceof ScenarioEvent.FaultApplied);
                }
                assertThat(second.acknowledged())
                        .as("%s: the rule fires once, so the next request is acknowledged", id)
                        .isTrue();
            }
        }
    }

    private void assertFaultRecorded(ObservationProbe probe, FaultRule rule, String id) {
        ScenarioEvent.FaultApplied applied = probe.awaitFirst(ScenarioEvent.FaultApplied.class, observationTimeout())
                .orElseThrow(() -> new AssertionError(id + ": no FaultApplied was recorded"));
        assertThat(applied.ruleId()).as("%s: the fault names its rule", id).isEqualTo(rule.id());
        assertThat(applied.phase()).as("%s: the fault names its phase", id).isEqualTo(rule.phase());
        if (rule.action() instanceof RuleAction.ResetConnection) {
            // A reset is not recorded as an orderly close: the record says which of the two happened (D2-03).
            assertThat(applied.actionKind().toLowerCase(Locale.ROOT))
                    .as("%s: the fault is recorded as a reset", id)
                    .contains("reset");
        }
        ObservationAsserts.assertOrderAndCausality(probe.events());
    }
}
