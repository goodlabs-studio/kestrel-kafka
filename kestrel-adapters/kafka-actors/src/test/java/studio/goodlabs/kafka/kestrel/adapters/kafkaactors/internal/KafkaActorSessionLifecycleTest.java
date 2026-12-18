// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import studio.goodlabs.kafka.kestrel.domain.scenario.PlanBuilder;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;
import org.apache.kafka.common.KafkaException;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Actor;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Close;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Open;

/**
 * A group member that completed its workload must not yield a passing outcome when its evidence was lost or its poll worker failed,
 * even though the plan never reads its errors (no CheckConsumerErrors). The behaviour is exercised through the session's own Open and
 * Close actions; the member's failure is placed with explicit synchronization on the member's own state change, never by sleeping.
 */
class KafkaActorSessionLifecycleTest {
    private static final String TOPIC = "orders";

    private static ActorWorkload plan() {
        return new PlanBuilder().operations(List.of(new Open("reader"), new Close("reader"))).build(TOPIC,List.of(Actor.consumer("reader", "orders-group", false)));
    }

    private static KafkaActorSession session(FakeMemberConsumer consumer, int maxFaults) {
        return new KafkaActorSession(plan(), new BootstrapEndpoints(List.of("127.0.0.1:1")),
                (id, topic, config) -> new GroupMember(id, topic, consumer, maxFaults));
    }

    private static void awaitInvalidated(KafkaActorSession session) {
        // await() synchronizes on the member's own notifications and fails the moment its evidence is lost or its worker fails.
        assertThrows(IllegalStateException.class, () -> session.member("reader").await(() -> false, 15_000, "an invalidating event"));
    }

    @Test void aMemberWhoseEvidenceOverflowedCannotBeClosedIntoAPassingOutcomeEvenWithoutAnErrorCheck() throws Exception {
        var consumer = new FakeMemberConsumer("reader", new ArrayList<>());
        Supplier<RuntimeException> failing = () -> new KafkaException("scripted consumer error");
        consumer.pollFailure = failing; // every poll surfaces an error; the member retains at most two
        var session = session(consumer, 2);
        try {
            session.execute(ActionId.generated(1), new Open("reader"));
            awaitInvalidated(session);
            var refusal = assertThrows(IllegalStateException.class, () -> session.execute(ActionId.generated(2), new Close("reader")));
            assertTrue(refusal.getMessage().contains("not retained"), refusal.getMessage());
        } finally {
            consumer.pollFailure = null;
            assertDoesNotThrow(() -> { try { session.close(); } catch (RuntimeException cleanup) { /* cleanup already attempted by Close */ } });
        }
    }

    @Test void aPollWorkerThatFailedAfterAnEarlierSuccessfulPollCycleCannotBeClosedIntoAPassingOutcome() throws Exception {
        var consumer = new FakeMemberConsumer("reader", new ArrayList<>());
        consumer.emptyPollsFirst = 1; // one poll cycle completes normally; the next poll then kills the worker
        consumer.pollFailure = () -> new IllegalStateException("poll worker defect"); // not a Kafka error: the worker dies
        var session = session(consumer, 4096);
        try {
            session.execute(ActionId.generated(1), new Open("reader"));
            assertTrue(consumer.polledEmpty.await(ControlledPeer.WATCHDOG_SECONDS, java.util.concurrent.TimeUnit.SECONDS),
                    "a poll cycle completed successfully before the worker failed");
            awaitInvalidated(session);
            var refusal = assertThrows(IllegalStateException.class, () -> session.execute(ActionId.generated(2), new Close("reader")));
            assertTrue(refusal.getMessage().contains("failed"), refusal.getMessage());
        } finally {
            assertDoesNotThrow(() -> { try { session.close(); } catch (RuntimeException cleanup) { /* cleanup already attempted by Close */ } });
        }
    }

    @Test void aHealthyMemberClosesCleanlyThroughTheSameSessionPath() throws Exception {
        var consumer = new FakeMemberConsumer("reader", new ArrayList<>());
        var session = session(consumer, 4096);
        try {
            session.execute(ActionId.generated(1), new Open("reader"));
            assertTrue(consumer.entered.await(ControlledPeer.WATCHDOG_SECONDS, java.util.concurrent.TimeUnit.SECONDS), "the member is polling");
            assertDoesNotThrow(() -> session.execute(ActionId.generated(2), new Close("reader")));
            assertTrue(consumer.closes == 1, "the consumer was closed once");
        } finally {
            session.close();
        }
    }
}
