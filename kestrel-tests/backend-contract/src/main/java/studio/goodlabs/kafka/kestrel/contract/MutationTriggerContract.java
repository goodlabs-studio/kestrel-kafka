package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultCapabilities;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;

/**
 * Required of a backend that advertises {@code fault.<phase>.mutation.api-N.<kind>} (ADR-0015 amendment, "counted triggers
 * with a completion barrier"): the Nth matching request of an API triggers a cluster mutation, with the guarantee a backend
 * can honestly give and nothing stronger.
 *
 * <ul>
 *   <li>Given a rule that moves a leader when the 2nd Produce of a partition is handled, when a client produces three times,
 *       then the first two Produces are handled natively (acknowledged, the one that claims the trigger included) and the third is acknowledged or told NOT_LEADER_OR_FOLLOWER, the rule's {@code FaultApplied} is the completion barrier and is
 *       recorded exactly once, the leader a client sees is the target once it is recorded, and the move runs
 *       <em>after</em> the request that claimed the trigger was handled and <em>before</em> its response is written: that
 *       request was not itself affected by it, the response it gets already reflects it, and the trace says so in its order
 *       (the barrier precedes the response that concludes the request, as every event of a request does);
 *   <li>the trigger is claimed once: later requests do not move it again.
 * </ul>
 *
 * <p>What is not promised, and so not asserted: that no other request is handled between the claim and the completion
 * (intervening requests are permitted), nor that the move and the claim are atomic. A backend that gives that stronger
 * guarantee says so with a capability of its own, which this contract does not prove and no backend may advertise.
 */
public interface MutationTriggerContract extends ClusterMutationContract, ObservationFixture {

    Pattern MUTATION_TRIGGER = Pattern.compile("fault\\.([a-z-]+)\\.mutation\\.api-(\\d+)\\.([a-z-]+)");

    /** Whether {@code capability} is a mutation trigger cell. */
    static boolean isMutationTriggerId(CapabilityId capability) {
        return MUTATION_TRIGGER.matcher(capability.value()).matches();
    }

    /**
     * What a backend's test class supplies to send one request of an API other than Produce, by hand, and wait for its answer:
     * the requests of {@link ReadHoldContract.ReadHoldTraffic}, which are the ones this contract needs (Fetch, Heartbeat,
     * TxnOffsetCommit and AddPartitionsToTxn each answer, an error answer included, natively).
     */
    default Optional<ReadHoldContract.ReadHoldTraffic> triggerTraffic() {
        return Optional.empty();
    }

    private List<CapabilityId> advertisedTriggers() {
        return createBackend().capabilities().supported().stream()
                .filter(MutationTriggerContract::isMutationTriggerId)
                .sorted(Comparator.comparing(CapabilityId::value))
                .toList();
    }

    @Test
    default void theNthRequestTriggersAMoveThatCompletesAfterItsResponseAndIsRecordedOnce() {
        List<CapabilityId> advertised = advertisedTriggers();
        Assumptions.assumeFalse(advertised.isEmpty(), "no mutation trigger is advertised");
        requireObservation();
        requireArming();
        ClusterMutationContract.LeaderView view = leaderView().orElseThrow(() -> new AssertionError(
                "the backend advertises a mutation trigger but its test class supplies no LeaderView to prove it"));

        for (CapabilityId capability : advertised) {
            Matcher cell = MUTATION_TRIGGER.matcher(capability.value());
            assertThat(cell.matches()).isTrue();
            String id = capability.value();
            assertThat(cell.group(3)).as("%s: the one kind this contract drives", id).isEqualTo("move-leader");
            int api = Integer.parseInt(cell.group(2));
            assertThat(api == 0 || ReadHoldContract.READ_APIS.contains(api))
                    .as("%s: this contract has traffic for Produce and for the APIs of the signal hold traffic", id).isTrue();
            RequestPhase phase = RequestPhase.valueOf(cell.group(1).toUpperCase(java.util.Locale.ROOT).replace('-', '_'));
            ClusterSpecification three = new ClusterSpecification(
                    3, List.of(new TopicSpec("contract-topic", 1)), KafkaTarget.of(3, 7));
            try (ClusterSession session = createBackend().start(three)) {
                ObservationTraffic traffic = requireTraffic();
                TopicPartition partition = new TopicPartition("contract-topic", 0);
                int before = view.leaderOf(session, partition);
                int target = (before + 1) % 3;
                FaultRule rule = new FaultRule(
                        new RuleId("trigger-" + id),
                        api == 0
                                ? RequestSelector.of(new KafkaApiKey((short) 0), "contract-topic", 0, new Occurrence(2, OccurrenceScope.TOPIC_PARTITION))
                                : new RequestSelector(new KafkaApiKey((short) api), Optional.empty(), Optional.empty(), Optional.empty(),
                                        new Occurrence(2, OccurrenceScope.CLUSTER)),
                        phase,
                        new RuleAction.ApplyMutation(new ClusterMutation.MoveLeader(partition, new BrokerId(target))));
                assertThat(FaultCapabilities.required(rule)).as("the rule built for %s needs that capability", id).contains(capability);
                ArmedRule armed = session.faults().arm(rule);
                ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.from(armed.replayCursor().getAsLong()));

                if (api == 0) {
                    for (int i = 1; i <= 2; i++) {
                        assertThat(traffic.produce(session).acknowledged())
                                .as("%s: produce %d precedes the move and is handled natively, the one that claims the trigger "
                                        + "included", id, i).isTrue();
                    }
                    ObservationTraffic.ProduceResult after = traffic.produce(session);
                    assertThat(after.acknowledged() || after.errorCode().equals(java.util.OptionalInt.of(6)))
                            .as("%s: a request after the claim is acknowledged, or told by the old leader that it no longer leads "
                                    + "(NOT_LEADER_OR_FOLLOWER), which is what a leader move is for; never a lost connection or "
                                    + "another error: %s", id, after)
                            .isTrue();
                } else {
                    ReadHoldContract.ReadHoldTraffic sender = triggerTraffic().orElseThrow(() -> new AssertionError(
                            "the backend advertises a trigger on api " + api + " but its test class supplies no traffic to prove it"));
                    for (int i = 1; i <= 3; i++) {
                        assertThat(sender.start(session, api).awaitAnswered(java.time.Duration.ofSeconds(10)))
                                .as("%s: request %d is answered natively, the one that claims the trigger and the one after it "
                                        + "included (a move is not a lost connection)", id, i).isTrue();
                    }
                }

                ScenarioEvent.FaultApplied applied = probe.awaitFirst(ScenarioEvent.FaultApplied.class, observationTimeout())
                        .orElseThrow(() -> new AssertionError(id + ": the completion barrier (the rule's FaultApplied) never arrived"));
                assertThat(applied.ruleId()).isEqualTo(rule.id());
                assertThat(applied.phase()).as("%s: it names its phase", id).isEqualTo(phase);
                assertThat(view.leaderOf(session, partition))
                        .as("%s: the leader a client sees once the completion is recorded", id).isEqualTo(target);

                long boundary = traffic.lastRecordedSequence(session);
                assertThat(probe.awaitSequence(boundary, observationTimeout()))
                        .as("%s: the trace is delivered; subscription error %s", id, probe.error()).isTrue();
                List<ScenarioEvent> trace = probe.events();
                assertThat(trace.stream().filter(e -> e instanceof ScenarioEvent.FaultApplied).count())
                        .as("%s: the trigger is claimed once", id).isEqualTo(1);
                long responseOfTrigger = trace.stream()
                        .filter(e -> e instanceof ScenarioEvent.ResponseWritten w && w.requestId().equals(applied.requestId()))
                        .mapToLong(ScenarioEvent::sequence)
                        .findFirst()
                        .orElseThrow(() -> new AssertionError(id + ": the request that claimed the trigger has no recorded response"));
                assertThat(responseOfTrigger)
                        .as("%s: the response to the request that claimed the trigger is written only after the move completed "
                                + "(so the barrier precedes the response that concludes the request)", id)
                        .isGreaterThan(applied.sequence());
                ObservationAsserts.assertOrderAndCausality(trace);
            }
        }
    }
}
