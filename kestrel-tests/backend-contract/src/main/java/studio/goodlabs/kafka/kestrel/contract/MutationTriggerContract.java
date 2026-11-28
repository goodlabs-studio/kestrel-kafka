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
public interface MutationTriggerContract extends ClusterMutationContract, ObservationFixture, CoordinatorMoveContract {

    Pattern MUTATION_TRIGGER = Pattern.compile("fault\\.([a-z-]+)\\.mutation\\.api-(\\d+)\\.([a-z-]+)");

    /** Whether {@code capability} is a mutation trigger cell. */
    static boolean isMutationTriggerId(CapabilityId capability) {
        return MUTATION_TRIGGER.matcher(capability.value()).matches();
    }

    /** The group predicate of a TxnOffsetCommit rule, proven here because this contract is what drives that API with a rule on it. */
    CapabilityId TXN_OFFSET_COMMIT_GROUP = new CapabilityId("fault.match.api-28.group");

    /** Whether {@code capability} is proven by this contract: a trigger cell or the group predicate of the TxnOffsetCommit trigger. */
    static boolean isTriggerContractId(CapabilityId capability) {
        return isMutationTriggerId(capability) || capability.equals(TXN_OFFSET_COMMIT_GROUP);
    }

    /**
     * The groups and the transactional id the traffic of {@link ReadHoldContract.ReadHoldTraffic} names in its Heartbeat, TxnOffsetCommit and
     * AddPartitionsToTxn requests: the keys whose coordinator a trigger on those requests moves.
     */
    String HEARTBEAT_GROUP = "signal-hold-heartbeat";
    String TXN_OFFSET_COMMIT_GROUP_ID = "signal-hold-group";
    String TRANSACTIONAL_ID = "signal-hold-txn";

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
    default void theNthRequestTriggersAMoveThatCompletesBeforeItsResponseIsWrittenAndIsRecordedOnce() {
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
            String kind = cell.group(3);
            assertThat(kind).as("%s: the kinds this contract drives", id)
                    .isIn("move-leader", "move-group-coordinator", "move-transaction-coordinator");
            int api = Integer.parseInt(cell.group(2));
            assertThat(api == 0 || ReadHoldContract.READ_APIS.contains(api))
                    .as("%s: this contract has traffic for Produce and for the APIs of the signal hold traffic", id).isTrue();
            RequestPhase phase = RequestPhase.valueOf(cell.group(1).toUpperCase(java.util.Locale.ROOT).replace('-', '_'));
            ClusterSpecification three = new ClusterSpecification(
                    3, List.of(new TopicSpec("contract-topic", 1)), KafkaTarget.of(3, 7));
            try (ClusterSession session = createBackend().start(three)) {
                ObservationTraffic traffic = requireTraffic();
                TopicPartition partition = new TopicPartition("contract-topic", 0);
                boolean leader = kind.equals("move-leader");
                boolean groupKind = kind.equals("move-group-coordinator");
                String key = api == 12 ? HEARTBEAT_GROUP : api == 28 ? TXN_OFFSET_COMMIT_GROUP_ID : TRANSACTIONAL_ID;
                CoordinatorRehashContract.CoordinatorView coordinators = leader ? null : moveCoordinatorView().orElseThrow(() -> new AssertionError(
                        "the backend advertises " + id + " but its test class supplies no CoordinatorView to prove it"));
                java.util.function.IntSupplier read = () -> leader ? view.leaderOf(session, partition)
                        : groupKind ? coordinators.coordinatorOf(session, key) : coordinators.coordinatorOfTransaction(session, key);
                int before = read.getAsInt();
                int target = (before + 1) % 3;
                String bystander = "bystander-of-" + key;
                int bystanderBefore = leader ? -1
                        : groupKind ? coordinators.coordinatorOf(session, bystander) : coordinators.coordinatorOfTransaction(session, bystander);
                ClusterMutation mutation = leader ? new ClusterMutation.MoveLeader(partition, new BrokerId(target))
                        : groupKind ? ClusterMutation.MoveGroupCoordinator.of(key) : ClusterMutation.MoveTransactionCoordinator.of(key);
                // A request of a group is selected by the group where the API carries one: the predicate is part of what is proven.
                Optional<String> group = api == 12 || api == 28 ? Optional.of(key) : Optional.empty();
                FaultRule rule = new FaultRule(
                        new RuleId("trigger-" + id),
                        api == 0
                                ? RequestSelector.of(new KafkaApiKey((short) 0), "contract-topic", 0, new Occurrence(2, OccurrenceScope.TOPIC_PARTITION))
                                : new RequestSelector(new KafkaApiKey((short) api), Optional.empty(), Optional.empty(), group,
                                        new Occurrence(2, OccurrenceScope.CLUSTER)),
                        phase,
                        new RuleAction.ApplyMutation(mutation));
                assertThat(FaultCapabilities.required(rule)).as("the rule built for %s needs that capability", id).contains(capability);
                ArmedRule armed = session.faults().arm(rule);
                // From the start of the session, not from the arming cursor (ADR-0006: that is the sequence of RuleArmed, not the
                // start of a causally complete trace). The reads above are requests on the wire, and the response to one can be
                // recorded after the arming, so a window that begins there can hold a response whose request it does not. The
                // causality check below is the strict one, and it needs the whole trace; the trigger is identified by the rule's
                // FaultApplied, never by assuming nothing else was in flight.
                ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.startOfSession());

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
                assertThat(read.getAsInt())
                        .as("%s: the leader or coordinator a client sees once the completion is recorded", id).isEqualTo(target);
                if (!leader) {
                    int bystanderAfter = groupKind
                            ? coordinators.coordinatorOf(session, bystander) : coordinators.coordinatorOfTransaction(session, bystander);
                    assertThat(bystanderAfter).as("%s: no other key's coordinator moved", id).isEqualTo(bystanderBefore);
                }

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

    @Test
    default void aGroupPredicateOnATxnOffsetCommitSelectsOnlyThatGroupsRequests() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(TXN_OFFSET_COMMIT_GROUP),
                "the group predicate of TxnOffsetCommit is not advertised");
        requireObservation();
        requireArming();
        CoordinatorRehashContract.CoordinatorView coordinators = moveCoordinatorView().orElseThrow(() -> new AssertionError(
                "the backend advertises " + TXN_OFFSET_COMMIT_GROUP + " but its test class supplies no CoordinatorView to prove it"));
        ReadHoldContract.ReadHoldTraffic sender = triggerTraffic().orElseThrow(() -> new AssertionError(
                "the backend advertises " + TXN_OFFSET_COMMIT_GROUP + " but its test class supplies no traffic to prove it"));
        ClusterSpecification three = new ClusterSpecification(3, List.of(new TopicSpec("contract-topic", 1)), KafkaTarget.of(3, 7));
        try (ClusterSession session = createBackend().start(three)) {
            int before = coordinators.coordinatorOf(session, TXN_OFFSET_COMMIT_GROUP_ID);
            FaultRule other = new FaultRule(new RuleId("other-group"),
                    new RequestSelector(new KafkaApiKey((short) 28), Optional.empty(), Optional.empty(), Optional.of("some-other-group"),
                            new Occurrence(1, OccurrenceScope.CLUSTER)),
                    RequestPhase.BEFORE_APPLY, new RuleAction.ApplyMutation(ClusterMutation.MoveGroupCoordinator.of(TXN_OFFSET_COMMIT_GROUP_ID)));
            ArmedRule armed = session.faults().arm(other);
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.from(armed.replayCursor().getAsLong()));
            for (int i = 1; i <= 2; i++) {
                assertThat(sender.start(session, 28).awaitAnswered(java.time.Duration.ofSeconds(10)))
                        .as("a TxnOffsetCommit of another group is answered natively").isTrue();
            }
            // Absence is judged over concluded evidence, not over a silence: both requests are first recorded as answered (a
            // ResponseWritten for each TxnOffsetCommit), so a fault that was going to be applied to either has been recorded by
            // then (ADR-0006: a request's FaultApplied precedes its response).
            assertThat(probe.awaitMatching(events -> answeredTxnOffsetCommits(events) >= 2, observationTimeout()))
                    .as("both requests are recorded as answered; the stream ended with %s", probe.error()).isTrue();
            assertThat(probe.error()).as("the observation stream is intact").isEmpty();
            assertThat(probe.events())
                    .as("a rule for another group is not matched by this group's requests, so it never fires")
                    .noneMatch(e -> e instanceof ScenarioEvent.FaultApplied || e instanceof ScenarioEvent.RuleMatched);
            assertThat(coordinators.coordinatorOf(session, TXN_OFFSET_COMMIT_GROUP_ID)).as("nothing moved").isEqualTo(before);
        }
    }

    private static long answeredTxnOffsetCommits(List<ScenarioEvent> events) {
        java.util.Set<studio.goodlabs.kafka.kestrel.domain.event.RequestId> requests = new java.util.HashSet<>();
        for (ScenarioEvent e : events) {
            if (e instanceof ScenarioEvent.RequestObserved r && r.api().equals(new KafkaApiKey((short) 28))) {
                requests.add(r.requestId());
            }
        }
        return events.stream()
                .filter(e -> e instanceof ScenarioEvent.ResponseWritten w && requests.contains(w.requestId()))
                .count();
    }
}
