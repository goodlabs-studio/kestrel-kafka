// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntFunction;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver;
import studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource;
import studio.goodlabs.kafka.kestrel.determinism.VirtualWaits;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolAssertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.event.HoldState;
import studio.goodlabs.kafka.kestrel.domain.event.ResponseDelivery;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.outcome.FailureReason;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;

/**
 * The three postconditions of the step engine that used to end a run as an assertion failure without any assertion in
 * the definition, each as a positive case (the premise holds and the run goes on) and a negative case (the premise is
 * not established, and the outcome says so):
 *
 * <ul>
 *   <li>the empty-group wait is a wait: a group that never empties, whatever its membership, ends the run at the
 *       deadline the step declares ({@code Failed(DEADLINE_EXCEEDED)}), never as an assertion failure;
 *   <li>a retained answer that must resolve after the observed peer departure without delivery;
 *   <li>a withheld response that must be discarded with the coordinator connections;
 * </ul>
 *
 * the last two end the run {@code Invalid} when their premise is not established: required evidence is inadmissible,
 * which is not behaviour that contradicts a declared expectation. Every wait is on a time the test controls.
 */
@Timeout(value = 60, unit = java.util.concurrent.TimeUnit.SECONDS)
class StepPostconditionsTest {

    private static final ClusterSpecification SPEC =
            new ClusterSpecification(1, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 7));
    private static final Duration STEP_TIMEOUT = Duration.ofMillis(450);
    private static final Duration POLL = Duration.ofMillis(150);
    private static final String GROUP = "g";

    private final ManualTimeSource time = new ManualTimeSource();

    private record Nothing() implements WorkloadObservations {}

    private static ProtocolAssertion anyTrace() {
        return new ProtocolAssertion() {
            @Override
            public String name() {
                return "trace";
            }

            @Override
            public AssertionResult evaluate(List<ScenarioEvent> trace) {
                return AssertionResult.pass("trace");
            }
        };
    }

    private ScenarioOutcome run(ScriptedCluster cluster, List<Step> steps, WorkloadDriver workload) throws Exception {
        return VirtualWaits.get(start(cluster, steps, workload));
    }

    private java.util.concurrent.CompletableFuture<ScenarioOutcome> start(
            ScriptedCluster cluster, List<Step> steps, WorkloadDriver workload) {
        Scenario scenario = new Scenario("postconditions", SPEC, Set.of(), steps, List.of(anyTrace()), Duration.ofSeconds(20));
        return VirtualWaits.start(() -> new ScenarioExecutionService(
                        cluster, StepScenarioRunner.withWorkload(workload).withTimeSource(time)).execute(scenario));
    }

    // ---------------------------------------------------------------------------------------------------------
    // 1. The empty-group wait
    // ---------------------------------------------------------------------------------------------------------

    private static StateValue.GroupStateValue group(String... members) {
        List<StateValue.GroupMemberState> states = new ArrayList<>();
        for (String member : members) {
            states.add(new StateValue.GroupMemberState(member, Optional.empty(), Map.of()));
        }
        return new StateValue.GroupStateValue(GROUP, true, members.length == 0 ? "Empty" : "Stable", 1, states);
    }

    private static final Step.AwaitGroupEmpty EXPIRY = new Step.AwaitGroupEmpty("expired", "initial", GROUP, STEP_TIMEOUT);

    /** The group as the backend shows it at each read: the first read is the witness of the sole member, the rest are the wait. */
    private ScriptedCluster groupAs(IntFunction<StateValue.GroupStateValue> atRead) {
        Set<CapabilityId> capabilities = new HashSet<>(ScriptedCluster.EVERYTHING);
        capabilities.addAll(EXPIRY.requiredCapabilities());
        ScriptedCluster cluster = new ScriptedCluster(Set.copyOf(capabilities)).onTime(time);
        AtomicInteger reads = new AtomicInteger();
        cluster.stateScript = request -> {
            int read = reads.getAndIncrement();
            return new StateSnapshot(request.query(), new StateAnswer.Present(atRead.apply(read)), OptionalLong.of(read + 1L),
                    ConsistencyGuarantee.AT_LEAST_FRONTIER, "scripted");
        };
        return cluster;
    }

    /** The wait follows the witness of the sole member, inside a live checkpoint of the workload, as the causality of the steps requires. */
    private static List<Step> groupSteps() {
        return List.of(new Step.StartWorkload(), new Step.AwaitWorkloadCheckpoint("open", Step.CheckpointMode.LIVE_CONTROL_LANE),
                new Step.Witness("initial", EXPIRY.request(), Step.WitnessTiming.WHEN_REACHED), EXPIRY,
                new Step.ResumeWorkload("open"), new Step.AwaitWorkload());
    }

    private static WorkloadDriver liveWorkload() {
        return (WorkloadDriver.Cooperative) (endpoints, checkpoints) -> {
            checkpoints.checkpoint("open");
            return new Nothing();
        };
    }

    /** Lets the step's own wait pass {@code polls} of its poll intervals, each ended exactly where the step puts it. */
    private void passPolls(java.util.concurrent.Future<?> running, long start, int polls) throws Exception {
        for (int poll = 1; poll <= polls; poll++) {
            long end = Math.min(POLL.toNanos() * poll, STEP_TIMEOUT.toNanos());
            VirtualWaits.blockedUntil(time, start + end, running, "the empty-group wait, poll " + poll);
            time.advance(Duration.ofNanos(end - POLL.toNanos() * (poll - 1)));
        }
    }

    @Test
    void aGroupThatEmptiesAfterTheWitnessedSoleMemberLeftEndsTheWaitAndTheRunProceeds() throws Exception {
        ScriptedCluster cluster = groupAs(read -> read < 2 ? group("m1") : group());
        long start = time.nanoTime();
        var running = start(cluster, groupSteps(), liveWorkload());

        passPolls(running, start, 1);

        assertThat(VirtualWaits.get(running)).as("the premise held: the group emptied").isInstanceOf(ScenarioOutcome.Passed.class);
    }

    @Test
    void aGroupWhoseMembershipChangesBeforeItEmptiesIsStillJustAWaitAndTheRunProceeds() throws Exception {
        // Another member joined while the witnessed one was still there: the wait is on emptiness, not on who is in the group.
        ScriptedCluster cluster = groupAs(read -> read == 0 ? group("m1") : read < 3 ? group("m1", "m2") : group());
        long start = time.nanoTime();
        var running = start(cluster, groupSteps(), liveWorkload());

        passPolls(running, start, 2);

        assertThat(VirtualWaits.get(running)).isInstanceOf(ScenarioOutcome.Passed.class);
    }

    @Test
    void aGroupWhoseWitnessedMemberWasReplacedByAnotherThatLaterLeavesIsStillOnlyAWaitAndTheRunProceeds() throws Exception {
        // The wait judges nothing about who is in the group between its start and its end: the experiment that uses it
        // (the coordinator outage) states initial and terminal membership and the heartbeat traffic in its own assertions.
        ScriptedCluster cluster = groupAs(read -> read == 0 ? group("m1") : read < 3 ? group("m2") : group());
        long start = time.nanoTime();
        var running = start(cluster, groupSteps(), liveWorkload());

        passPolls(running, start, 2);

        assertThat(VirtualWaits.get(running)).isInstanceOf(ScenarioOutcome.Passed.class);
    }

    @Test
    void aGroupThatNeverEmptiesWithAnotherMemberEndsAtTheStepsDeclaredDeadlineNotAsAnAssertionFailure() throws Exception {
        ScriptedCluster cluster = groupAs(read -> read == 0 ? group("m1") : group("m1", "m2"));
        long start = time.nanoTime();
        var running = start(cluster, groupSteps(), liveWorkload());

        passPolls(running, start, 3);
        ScenarioOutcome outcome = VirtualWaits.get(running);

        assertThat(time.nanoTime() - start).as("it waited for exactly the declared bound").isEqualTo(STEP_TIMEOUT.toNanos());
        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Failed.class, failed ->
                assertThat(failed.reason()).as("a wait that never ends is a deadline").isEqualTo(FailureReason.DEADLINE_EXCEEDED));
    }

    @Test
    void aGroupThatNeverEmptiesWithOnlyTheWitnessedMemberEndsAtTheSameDeadline() throws Exception {
        ScriptedCluster cluster = groupAs(read -> group("m1"));
        long start = time.nanoTime();
        var running = start(cluster, groupSteps(), liveWorkload());

        passPolls(running, start, 3);

        assertThat(VirtualWaits.get(running)).isInstanceOfSatisfying(ScenarioOutcome.Failed.class, failed ->
                assertThat(failed.reason()).isEqualTo(FailureReason.DEADLINE_EXCEEDED));
    }

    // ---------------------------------------------------------------------------------------------------------
    // 2. and 3. The release of a withheld response
    // ---------------------------------------------------------------------------------------------------------

    private static RuleId withheld() {
        return new RuleId("withheld");
    }

    private static final RequestSelector PRODUCE_ONCE =
            RequestSelector.of(KnownKafkaIds.PRODUCE, "t", 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION));

    /** The response is withheld on signal; to be released after the peer's close it is also retained across that close. */
    private static FaultRule withhold(boolean retainedAcrossPeerClose) {
        return new FaultRule(withheld(), PRODUCE_ONCE, RequestPhase.BEFORE_SEND, new RuleAction.WithholdResponse(
                Optional.empty(), Optional.empty(), retainedAcrossPeerClose ? Optional.of(Duration.ofSeconds(5)) : Optional.empty()));
    }

    /** A run that withholds a response, takes what is before the release, releases (the last step given), and awaits the workload. */
    private static List<Step> steps(Step... beforeThenRelease) {
        Step release = beforeThenRelease[beforeThenRelease.length - 1];
        boolean retained = ((Step.ReleaseHold) release).peerCloseTimeout().isPresent();
        RuleId wait = new RuleId("kestrel-wait-1");
        List<Step> steps = new ArrayList<>(List.of(new Step.Inject(withhold(retained))));
        steps.addAll(List.of(beforeThenRelease).subList(0, beforeThenRelease.length - 1));
        steps.addAll(List.of(new Step.PrepareObservation(wait, PRODUCE_ONCE), new Step.StartWorkload(), new Step.AwaitObservation(wait),
                release, new Step.AwaitWorkload()));
        return steps;
    }

    /** A backend that advertises what the steps of the scenario need, with holds. */
    private ScriptedCluster backendWith(List<Step> steps) {
        Set<CapabilityId> capabilities = new HashSet<>(ScriptedCluster.WITH_HOLDS);
        for (Step step : steps) {
            capabilities.addAll(step.requiredCapabilities());
        }
        return new ScriptedCluster(Set.copyOf(capabilities)).onTime(time);
    }

    private static WorkloadDriver oneProduce(ScriptedCluster cluster, boolean thenThePeerLeaves) {
        return endpoints -> {
            cluster.only().request(KnownKafkaIds.PRODUCE, "t", 0);
            if (thenThePeerLeaves) {
                cluster.only().peerCloses();
            }
            return new Nothing();
        };
    }

    // -- 2. a retained answer that must resolve after the observed peer departure, without delivery

    private static final Step.ReleaseHold RETAINED = new Step.ReleaseHold(
            withheld(), Optional.empty(), Optional.of(Duration.ofSeconds(5)));

    private static ResponseDelivery peerClosedBeforeTheWrite() {
        return new ResponseDelivery(ResponseDelivery.Outcome.PEER_CLOSED, Optional.of(ResponseDelivery.PeerClose.FIN),
                ResponseDelivery.Attempt.NOT_ATTEMPTED, Optional.empty());
    }

    private static ResponseDelivery writtenToTheSocket() {
        return new ResponseDelivery(ResponseDelivery.Outcome.WRITTEN, Optional.empty(), ResponseDelivery.Attempt.ACCEPTED, Optional.empty());
    }

    @Test
    void aRetainedAnswerThatResolvedAfterThePeerDepartureWithoutDeliveryLetsTheRunProceed() throws Exception {
        ScriptedCluster cluster = backendWith(steps(RETAINED));
        cluster.releasedResponseDelivery = Optional.of(peerClosedBeforeTheWrite());

        ScenarioOutcome outcome = run(cluster, steps(RETAINED), oneProduce(cluster, true));

        assertThat(outcome).as("the premise held: the client was gone before the answer could be delivered")
                .isInstanceOf(ScenarioOutcome.Passed.class);
        assertThat(cluster.only().holdOutcomes()).singleElement().satisfies(o -> {
            assertThat(o.state()).isEqualTo(HoldState.RELEASED);
            assertThat(o.delivery()).contains(peerClosedBeforeTheWrite());
        });
    }

    @Test
    void aRetainedAnswerTheBackendClaimsItWroteIsAnUnestablishedPremiseNotAnAssertionFailure() throws Exception {
        ScriptedCluster cluster = backendWith(steps(RETAINED));
        cluster.releasedResponseDelivery = Optional.of(writtenToTheSocket());

        ScenarioOutcome outcome = run(cluster, steps(RETAINED), oneProduce(cluster, true));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Invalid.class, invalid ->
                assertThat(invalid.detail()).contains("premise").contains("peer departure"));
    }

    @Test
    void aRetainedAnswerThatResolvedWithoutAnyDeliveryRecordIsAnUnestablishedPremiseNotAnAssertionFailure() throws Exception {
        ScriptedCluster cluster = backendWith(steps(RETAINED)); // the backend states nothing of what became of the write

        ScenarioOutcome outcome = run(cluster, steps(RETAINED), oneProduce(cluster, true));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.Invalid.class);
    }

    // -- 3. a withheld response that must be discarded with the coordinator connections

    private static final String COORDINATOR = "coordinator";

    private static final Step.Witness TOPOLOGY = new Step.Witness(COORDINATOR,
            StateRequest.unordered(new StateQuery.Topology(Set.of(), Set.of(GROUP))), Step.WitnessTiming.WHEN_REACHED);

    private static final Step.ReleaseHold SEVER = new Step.ReleaseHold(withheld(), Optional.of(COORDINATOR));

    /** The scripted backend serves its requests as broker 1: the coordinator the independent topology names. */
    private ScriptedCluster severableBackend(int coordinator) {
        ScriptedCluster cluster = backendWith(steps(TOPOLOGY, SEVER));
        cluster.stateScript = request -> StateSnapshot.unordered(request.query(), new StateValue.TopologyValue(
                List.of(coordinator), List.of(), List.of(new StateValue.GroupCoordinator(GROUP, coordinator))), "scripted");
        return cluster;
    }

    @Test
    void aWithheldResponseDiscardedWithTheCoordinatorConnectionsLetsTheRunProceed() throws Exception {
        ScriptedCluster cluster = severableBackend(1);
        cluster.closingBrokerConnectionsLosesTheConnection = true;

        ScenarioOutcome outcome = run(cluster, steps(TOPOLOGY, SEVER), oneProduce(cluster, false));

        assertThat(outcome).as("the premise held: the response was lost with the connections").isInstanceOf(ScenarioOutcome.Passed.class);
        ScriptedCluster.Session session = cluster.only();
        assertThat(session.operations()).contains("mutate:close-broker-connections");
        assertThat(session.holdOutcomes()).singleElement().satisfies(o -> assertThat(o.state()).isEqualTo(HoldState.DISCARDED));
    }

    @Test
    void aWithheldResponseTheBackendReleasedInsteadOfDiscardingIsAnUnestablishedPremiseNotAnAssertionFailure() throws Exception {
        ScriptedCluster cluster = severableBackend(1); // closing the connections drops nothing, so the release delivers it

        ScenarioOutcome outcome = run(cluster, steps(TOPOLOGY, SEVER), oneProduce(cluster, false));

        assertThat(outcome).isInstanceOfSatisfying(ScenarioOutcome.Invalid.class, invalid ->
                assertThat(invalid.detail()).contains("premise").contains("discarded"));
        assertThat(cluster.only().holdOutcomes()).singleElement().satisfies(o -> assertThat(o.state()).isEqualTo(HoldState.RELEASED));
    }

    @Test
    void aResponseHeldOnAnotherBrokerThanTheWitnessedCoordinatorIsInfrastructureNotAPremiseOfTheSteps() throws Exception {
        // The held response cannot even be attributed to the coordinator: that is the evidence of the run, not the premise of a step.
        ScriptedCluster cluster = severableBackend(2);
        cluster.closingBrokerConnectionsLosesTheConnection = true;

        ScenarioOutcome outcome = run(cluster, steps(TOPOLOGY, SEVER), oneProduce(cluster, false));

        assertThat(outcome).isInstanceOf(ScenarioOutcome.InfrastructureError.class);
        assertThat(cluster.only().operations()).doesNotContain("mutate:close-broker-connections");
    }
}
