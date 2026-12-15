// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/**
 * An observation that polls or waits is a request (when to stop, whether to record errors) and the definition states what it must have returned or seen
 * (#525, S21, fifth tranche): exactly once, in the kind of the operation, in agreement with the stop condition of the request and with the topology of the
 * plan. Whether what was observed is the stated thing is the oracle's verdict ({@code ActionAnswerOracleTest}), never an admission failure.
 */
class ObservationJudgmentTest {
    private static ActionRef at(int ordinal) { return ActionRef.generated(ordinal); }

    private static List<Assertion> states(ActionAnswerOracle.Answer... answers) { return List.of(new ActionAnswerOracle(List.of(answers))); }

    private static ActionAnswerOracle.Polled polled(int ordinal, ActionAnswerOracle.Delivery delivery, ActionAnswerOracle.PollErrors errors) {
        return new ActionAnswerOracle.Polled(at(ordinal), delivery, errors);
    }

    private static ActionAnswerOracle.Exact exact(ActionAnswerOracle.DeliveredRecord... records) { return new ActionAnswerOracle.Exact(List.of(records)); }

    private static ActionAnswerOracle.DeliveredRecord rec(int partition, long offset, String value) { return new ActionAnswerOracle.DeliveredRecord(partition, offset, value); }

    private static void refused(String why, ActorWorkload plan, List<Assertion> assertions) {
        assertThrows(IllegalArgumentException.class, () -> OperationJudgment.require(plan, assertions), why);
    }

    private static final ActionAnswerOracle.PollErrors STRICT = ActionAnswerOracle.PollErrors.STRICT;

    @Test void aPollIsJudgedByAStatementThatAgreesWithItsStopCondition() {
        var plan = new PlanBuilder().operations(List.of(new Open("reader"), new PollRecords("reader", 2, 5000), new Close("reader"))).build("t",List.of(Actor.subscribedConsumer("reader")));
        assertDoesNotThrow(() -> OperationJudgment.require(plan, states(polled(2, exact(rec(0, 0, "a"), rec(0, 1, "b")), STRICT))));
        assertDoesNotThrow(() -> OperationJudgment.require(plan, states(new ActionAnswerOracle.Observed(at(2)))), "observed only is explicit and waives nothing but the verdict");
        refused("no statement", plan, List.of(new ActionAnswerOracle(List.of(new ActionAnswerOracle.Observed(at(1))))));
        refused("a statement of more records than the poll stops after", plan, states(polled(2, exact(rec(0, 0, "a"), rec(0, 1, "b"), rec(0, 2, "c")), STRICT)));
        refused("a statement that ends in an error where the poll stops at records", plan, states(polled(2, new ActionAnswerOracle.ErrorOnly(1), STRICT)));
        refused("errors permitted by a poll that does not record them", plan, states(polled(2, exact(rec(0, 0, "a"), rec(0, 1, "b")), ActionAnswerOracle.PollErrors.ANY)));
        refused("a prefix for a consumer that is not an explicit manual group member", plan, states(polled(2, new ActionAnswerOracle.Prefix(List.of(rec(0, 0, "a"), rec(0, 1, "b"))), STRICT)));
        refused("another kind of answer", plan, states(new ActionAnswerOracle.ListOffset(at(2), 1)));
        refused("two statements for one poll", plan, List.of(new ActionAnswerOracle(List.of(polled(2, exact(rec(0, 0, "a"), rec(0, 1, "b")), STRICT))),
                new ActionAnswerOracle(List.of(new ActionAnswerOracle.Observed(at(2))))));
    }

    @Test void aPollThatStopsAtAnErrorIsJudgedByTheErrorItMustHaveEndedIn() {
        var plan = new PlanBuilder().operations(List.of(new OpenDirectConsumer("reader", List.of(new DirectPartition(0, 0)), ResetPolicy.NONE, 1),
                new PollRecords("reader", 0, true, true, 5000), new Close("reader"))).build("t",List.of(Actor.directConsumer("reader")));
        assertDoesNotThrow(() -> OperationJudgment.require(plan, states(polled(2, new ActionAnswerOracle.ErrorOnly(1), STRICT))));
        refused("records where the poll stops at an error", plan, states(polled(2, exact(rec(0, 0, "a")), STRICT)));
    }

    @Test void aDirectConsumerIsOnlyStatedToHaveReadPartitionsItIsAssigned() {
        var plan = new PlanBuilder().operations(List.of(new OpenDirectConsumer("reader", List.of(new DirectPartition(0, 0)), ResetPolicy.NONE, 1),
                new PollRecords("reader", 1, 5000), new Close("reader"))).build("t",List.of(Actor.directConsumer("reader")));
        assertDoesNotThrow(() -> OperationJudgment.require(plan, states(polled(2, exact(rec(0, 0, "a")), STRICT))));
        refused("a record of a partition the consumer is not assigned", plan, states(polled(2, exact(rec(1, 0, "a")), STRICT)));
    }

    @Test void aManualGroupConsumerMayBeStatedToHaveReadAPrefix() {
        var plan = new PlanBuilder().operations(List.of(new OpenGroupConsumer("g", ResetPolicy.EARLIEST), new PollRecords("g", 1, 5000), new Close("g"))).build("t",List.of(Actor.manualGroupConsumer("g", "group")));
        assertDoesNotThrow(() -> OperationJudgment.require(plan, states(polled(2, new ActionAnswerOracle.Prefix(List.of(rec(0, 3, "r3"))), STRICT))));
    }

    @Test void aNativePollStatementAgreesWithTheValueOrConditionItWaitsFor() {
        java.util.function.BiFunction<PollNative, ActionAnswerOracle.Polled, Runnable> check = (poll, statement) ->
                () -> OperationJudgment.require(new PlanBuilder().operations(List.of(new Open("reader"), poll, new Close("reader"))).build("t",List.of(Actor.subscribedConsumer("reader"))), states(statement));
        var nonEmpty = new PollNative("reader", PollMode.NONEMPTY, "", false, 5000);
        assertDoesNotThrow(() -> check.apply(nonEmpty, polled(2, new ActionAnswerOracle.NonEmpty(), STRICT)).run());
        assertThrows(IllegalArgumentException.class, () -> check.apply(nonEmpty, polled(2, new ActionAnswerOracle.Contains("a"), STRICT)).run());
        var contains = new PollNative("reader", PollMode.CONTAINS_VALUE, "v", true, 5000);
        assertDoesNotThrow(() -> check.apply(contains, polled(2, new ActionAnswerOracle.Contains("v"), ActionAnswerOracle.PollErrors.ANY)).run());
        assertThrows(IllegalArgumentException.class, () -> check.apply(contains, polled(2, new ActionAnswerOracle.Contains("other"), ActionAnswerOracle.PollErrors.ANY)).run(), "the value it waits for");
        assertThrows(IllegalArgumentException.class, () -> check.apply(contains, polled(2, new ActionAnswerOracle.Contains("v"), STRICT)).run(), "it records errors, so the statement says which");
        var call = new PollNative("reader", PollMode.ONE_CALL, "", true, 1000);
        assertDoesNotThrow(() -> check.apply(call, polled(2, new ActionAnswerOracle.Empty(), ActionAnswerOracle.PollErrors.ANY)).run());
        assertDoesNotThrow(() -> check.apply(call, polled(2, new ActionAnswerOracle.Unrestricted(), ActionAnswerOracle.PollErrors.ANY)).run());
        assertThrows(IllegalArgumentException.class, () -> check.apply(call, polled(2, new ActionAnswerOracle.NonEmpty(), ActionAnswerOracle.PollErrors.ANY)).run(), "a single call cannot be required to return a record");
    }

    @Test void aMemberWaitsForTheValuesItsStatementRequires() {
        var plan = new PlanBuilder().operations(List.of(new Open("member"), new AwaitValues("member", List.of("a", "b"), 5000), new Close("member"))).build("t",List.of(Actor.consumer("member", "g", false)));
        assertDoesNotThrow(() -> OperationJudgment.require(plan, states(new ActionAnswerOracle.ValuesReceived(at(2), List.of("a", "b"), true))));
        assertDoesNotThrow(() -> OperationJudgment.require(plan, states(new ActionAnswerOracle.ValuesReceived(at(2), List.of("a", "b"), false))));
        refused("other values than the wait is for", plan, states(new ActionAnswerOracle.ValuesReceived(at(2), List.of("a"), true)));
    }

    @Test void anAssignmentWaitNamesTheMembersAndThePartitionCountItsOwnershipStates() {
        var members = List.of(Actor.consumer("a", "g", false), Actor.consumer("b", "g", false));
        var plan = new PlanBuilder().operations(List.of(new Open("a"), new Open("b"), new AwaitAssignment(List.of("a", "b"), 3, 5000), new Close("a"), new Close("b"))).build("t",members);
        var ownership = new ActionAnswerOracle.AssignmentShares(at(3), List.of(new ActionAnswerOracle.Share("a", 2), new ActionAnswerOracle.Share("b", 1)), List.of(0, 1, 2));
        assertDoesNotThrow(() -> OperationJudgment.require(plan, states(ownership)));
        refused("another member", plan, states(new ActionAnswerOracle.AssignmentShares(at(3), List.of(new ActionAnswerOracle.Share("a", 3)), List.of(0, 1, 2))));
        refused("another number of partitions", plan, states(new ActionAnswerOracle.AssignmentShares(at(3), List.of(new ActionAnswerOracle.Share("a", 1), new ActionAnswerOracle.Share("b", 1)), List.of(0, 1))));
    }

    @Test void theStatementsOfSubscriptionPollsOwnershipAndRevocationsAreCheckedAgainstTheTopologyOfThePlan() {
        var reader = Actor.subscribedConsumer("reader");
        var subscription = new PlanBuilder().operations(List.of(new OpenSubscription("reader", List.of("a", "b"), 200, 2000, 500), new PollTopicRecords("reader", 1, true, 5000), new Close("reader"))).build("a",List.of(reader));
        var counts = Map.of("a", 1, "b", 1);
        java.util.function.Function<ActionAnswerOracle.TopicDelivered, List<Assertion>> topicPoll = r -> states(new ActionAnswerOracle.TopicDelivery(at(2), List.of(r), true));
        assertDoesNotThrow(() -> ActionAnswerAdmission.topology(subscription, counts, 1, topicPoll.apply(new ActionAnswerOracle.TopicDelivered("b", 0, 0, "v"))));
        assertThrows(IllegalArgumentException.class, () -> ActionAnswerAdmission.topology(subscription, counts, 1, topicPoll.apply(new ActionAnswerOracle.TopicDelivered("c", 0, 0, "v"))), "a topic the subscription does not name");
        assertThrows(IllegalArgumentException.class, () -> ActionAnswerAdmission.topology(subscription, counts, 1, topicPoll.apply(new ActionAnswerOracle.TopicDelivered("b", 1, 0, "v"))), "a partition the topic does not have");

        var group = new PlanBuilder().operations(List.of(new Open("m"), new BindPartition("m", "mine"), new CheckRevocations("m"), new Close("m"))).build("t",List.of(Actor.consumer("m", "g", false)));
        var bound = states(new ActionAnswerOracle.Revocations(at(3), List.of(List.of(new ActionAnswerOracle.BoundPartition("mine")))));
        assertDoesNotThrow(() -> ActionAnswerAdmission.topology(group, Map.of("t", 2), 2, bound));
        assertThrows(IllegalArgumentException.class, () -> ActionAnswerAdmission.topology(group, Map.of("t", 2), 2,
                states(new ActionAnswerOracle.Revocations(at(3), List.of(List.of(new ActionAnswerOracle.BoundPartition("other")))))), "a binding the plan never makes");
        assertThrows(IllegalArgumentException.class, () -> ActionAnswerAdmission.topology(group, Map.of("t", 2), 2,
                states(new ActionAnswerOracle.Revocations(at(3), List.of(List.of(new ActionAnswerOracle.FixedPartition(5)))))), "a partition outside the topic");
        assertThrows(IllegalArgumentException.class, () -> ActionAnswerAdmission.topology(group, Map.of("t", 2), 2,
                states(new ActionAnswerOracle.AssignmentShares(at(3), List.of(new ActionAnswerOracle.Share("m", 1)), List.of(7)))), "an owned partition outside the topic");
    }

    /**
     * Every poll, await and observation of a member in the catalogue is stated, by construction (the generic contract of {@code OperationJudgmentTest} strips each
     * family's statements and finds the plan refused); this holds it for the eight kinds named here, so that one of them cannot leave the answers family.
     */
    @Test void everyObservationThatPollsOrWaitsIsAnOperationWithAnAnswer() {
        for (var kind : List.<ActorWorkload.Action>of(new PollRecords("r", 1, 1000), new PollNative("r", PollMode.NONEMPTY, "", false, 1000), new PollTopicRecords("r", 1, false, 1000),
                new AwaitValues("m", List.of("a"), 1000), new CheckRevocations("m"), new AwaitAssignment(List.of("m"), 1, 1000), new ExternalFinish("e", 1000), new ProcessOne("t", "out", 1000))) {
            assertTrue(ActionAnswerAdmission.supports(kind), kind.getClass().getSimpleName());
            assertTrue(OperationJudgment.verdictBearing(kind), kind.getClass().getSimpleName());
        }
    }

    /** A requirement is a capability the experiment needs of its performer, never an answer or an assertion: no component of any of them states what an operation must observe. */
    @Test void aPerformerRequirementHoldsNoAnswerOfTheExperiment() {
        int seen = 0;
        for (var type : PerformerRequirement.class.getPermittedSubclasses()) {
            seen++;
            for (var component : type.getRecordComponents())
                assertTrue(!Assertion.class.isAssignableFrom(component.getType()) && !ActionAnswerOracle.Answer.class.isAssignableFrom(component.getType()) && !ActionRef.class.isAssignableFrom(component.getType()),
                        type.getSimpleName() + "." + component.getName());
        }
        assertEquals(8, seen, "the vocabulary of what the experiment needs of its performer");
    }

    /** A plan whose exchange addresses the controller directly, bypassing the target the performer's own clients use, needs the endpoint of the controller: derived from the operation, never stated by the definition. */
    @Test void aPlanThatAddressesTheControllerDirectlyNeedsAControllerEndpointAndNoOtherPlanDoes() {
        var listed = Catalogue.list().stream().filter(e -> e.id().equals("admin.validate-only")).reduce((first, second) -> second).orElseThrow();
        var definition = Catalogue.instantiate(listed.id(), listed.revision(), Map.of()).definition();
        var direct = definition.actorPlan().orElseThrow().actions().stream()
                .filter(a -> a.action() instanceof ActorWorkload.TopicAdmin t && t.route() == ActorWorkload.AdminRoute.DIRECT_CONTROLLER).map(PlannedAction::id).toList();
        assertEquals(1, direct.size());
        var requirements = PerformerRequirement.of(definition);
        assertEquals(List.of(new PerformerRequirement.ControllerEndpoint(direct.get(0))), requirements.stream().filter(PerformerRequirement.ControllerEndpoint.class::isInstance).toList());
        assertTrue(PerformerRequirement.of(Catalogue.instantiate("admin.not-controller-recovery", "3", Map.of()).definition()).stream().noneMatch(PerformerRequirement.ControllerEndpoint.class::isInstance));
        assertTrue(PerformerRequirement.of(Catalogue.instantiate("fetch.live-fenced-epoch", "5", Map.of()).definition()).stream().noneMatch(PerformerRequirement.ControllerEndpoint.class::isInstance));
    }

    @Test void theRequirementsTheEngineDerivesAreWhatTheManagedExecutorOnceReadFromTheDefinition() {
        var fenced = PerformerRequirement.of(Catalogue.instantiate("fetch.live-fenced-epoch", "5", Map.of()).definition());
        assertTrue(fenced.contains(new PerformerRequirement.FetchErrorFault(74)), fenced.toString());
        var outage = PerformerRequirement.of(Catalogue.instantiate("produce.leader-outage-bootstrap-up", Catalogue.list().stream().filter(e -> e.id().equals("produce.leader-outage-bootstrap-up")).findFirst().orElseThrow().revision(), Map.of()).definition());
        assertTrue(outage.contains(new PerformerRequirement.ProduceFailureDuringOutage()), outage.toString());
        var heartbeat = PerformerRequirement.of(Catalogue.instantiate("consumer.isolated-coordinator-move", "4", Map.of()).definition());
        assertTrue(heartbeat.contains(new PerformerRequirement.RefusedHeartbeatWindow()), heartbeat.toString());
        var spec = new TopicSpec("t", 1);
        assertEquals("t", spec.name());
    }
}
