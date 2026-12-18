// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport.Ack;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.TopicRef;

/**
 * Multi-topic addressing (#525, S17; algebra F4, fixture 2). A data-addressing action names the topic it addresses with a
 * {@link TopicRef}: absent means the plan's primary topic, a name means one declared cluster topic. The topic belongs to the action
 * (the request), so the receipt of the action is admitted only for the topic the action addressed.
 */
class TopicAddressingTest {
    private static final ActionId ORDERS = ActionId.generated(2), AUDIT = ActionId.generated(3);
    private static final List<TopicSpec> TOPICS = List.of(new TopicSpec("orders", 1), new TopicSpec("audit", 2));

    private static ActorWorkload.Record record(int partition, String value) { return new ActorWorkload.Record(new ActorWorkload.Fixed(partition), value); }

    private static ActorWorkload plan(TopicRef second, ActorWorkload.Record... auditRecords) {
        return new PlanBuilder().operations(List.of(
                new ActorWorkload.Open("p"),
                new ActorWorkload.Produce("p", List.of(record(0, "o-1")), 30_000, TopicRef.primary()),
                new ActorWorkload.Produce("p", List.of(auditRecords), 30_000, second),
                new ActorWorkload.Close("p"))).build("orders",List.of(ActorWorkload.Actor.idempotentProducer("p")));
    }

    @Test void aProduceToANamedTopicIsAdmittedWhenThatTopicIsDeclaredAndTheRecordsFitItsPartitions() {
        var plan = plan(TopicRef.named("audit"), record(1, "a-1"));
        assertDoesNotThrow(() -> plan.validateTopics(TOPICS));
        assertEquals("audit", plan.topicOf(TopicRef.named("audit")));
        assertEquals("orders", plan.topicOf(TopicRef.primary()));
    }

    @Test void aNamedTopicIsCheckedAgainstItsOwnPartitionCountNotThePrimaryOnes() {
        var tooHigh = assertThrows(IllegalArgumentException.class, () -> plan(TopicRef.named("audit"), record(2, "a-1")).validateTopics(TOPICS));
        assertTrue(tooHigh.getMessage().contains("audit"), tooHigh.getMessage());
        // partition 1 is outside the primary topic (one partition) and inside audit (two): the primary is never consulted for it
        assertDoesNotThrow(() -> plan(TopicRef.named("audit"), record(1, "a-1")).validateAgainst(List.of(), 1));
        assertThrows(IllegalArgumentException.class, () -> plan(TopicRef.primary(), record(1, "a-1")).validateAgainst(List.of(), 1));
    }

    @Test void aTopicTheClusterDoesNotDeclareIsRefusedNotCreated() {
        var plan = plan(TopicRef.named("ghost"), record(0, "g-1"));
        var refused = assertThrows(IllegalArgumentException.class, () -> plan.validateTopics(TOPICS));
        assertTrue(refused.getMessage().contains("ghost"), refused.getMessage());
    }

    @Test void thePrimaryTopicHasOneSpellingSoANamedReferenceToItIsRefused() {
        var plan = plan(TopicRef.named("orders"), record(0, "o-2"));
        var refused = assertThrows(IllegalArgumentException.class, () -> plan.validateTopics(TOPICS));
        assertTrue(refused.getMessage().contains("primary"), refused.getMessage());
    }

    @Test void aReceiptIsAdmittedOnlyForTheTopicItsActionAddressed() {
        var plan = plan(TopicRef.named("audit"), record(1, "a-1"));
        assertDoesNotThrow(() -> validate(plan, new Ack("orders", 0, 0, null, "o-1", ""), new Ack("audit", 1, 0, null, "a-1", "")));
        // negative control: the audit send reported as acknowledged on the primary topic is another topic's evidence
        var wrong = assertThrows(IllegalArgumentException.class, () -> validate(plan, new Ack("orders", 0, 0, null, "o-1", ""), new Ack("orders", 1, 0, null, "a-1", "")));
        assertTrue(wrong.getMessage().contains("receipt"), wrong.getMessage());
        var swapped = assertThrows(IllegalArgumentException.class, () -> validate(plan, new Ack("audit", 0, 0, null, "o-1", ""), new Ack("audit", 1, 0, null, "a-1", "")));
        assertTrue(swapped.getMessage().contains("receipt"), swapped.getMessage());
    }

    @Test void aSendWithoutItsReceiptIsInvalidWhicheverTopicItAddressed() {
        var plan = plan(TopicRef.named("audit"), record(1, "a-1"));
        var reports = new ArrayList<WorkloadObservations>();
        reports.add(new ClientOperationReport(List.of(new ClientOperationReport.Produced(ORDERS, "p", List.of(new Ack("orders", 0, 0, null, "o-1", ""))))));
        var missing = assertThrows(IllegalArgumentException.class,
                () -> ActorReportContract.validateJava(plan, new ActorReportContract.Completion(plan.ids(), List.of("p"), reports)));
        assertTrue(missing.getMessage().contains("Produce"), missing.getMessage());
    }

    private static ActorWorkload wirePlan(String routedTo, TopicRef addressed) {
        return new PlanBuilder().operations(List.of(
                new ActorWorkload.Open("w"),
                new ActorWorkload.WireConnect("w", 1, 20_000, routedTo),
                new ActorWorkload.WireProduce("w", 1, 7, "v", 20_000, addressed),
                new ActorWorkload.Close("w"))).build("orders",List.of(ActorWorkload.Actor.wire("w")));
    }

    @Test void anExactWireActionAddressesTheTopicItsRetainedRouteLeadsToAndNoOther() {
        assertDoesNotThrow(() -> wirePlan("audit", TopicRef.named("audit")).validateTopics(TOPICS));
        // connected to the audit partition's leader, a Produce that addresses the primary topic is not on its route, and neither is the reverse
        assertThrows(IllegalArgumentException.class, () -> wirePlan("audit", TopicRef.primary()));
        var other = assertThrows(IllegalArgumentException.class, () -> wirePlan("", TopicRef.named("audit")));
        assertTrue(other.getMessage().contains("declared partition leader"), other.getMessage());
    }

    private static void validate(ActorWorkload plan, Ack orders, Ack audit) {
        var reports = new ArrayList<WorkloadObservations>();
        reports.add(new ClientOperationReport(List.of(new ClientOperationReport.Produced(ORDERS, "p", List.of(orders)), new ClientOperationReport.Produced(AUDIT, "p", List.of(audit)))));
        ActorReportContract.validateJava(plan, new ActorReportContract.Completion(plan.ids(), List.of("p"), reports));
    }
}
