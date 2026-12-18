// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.OptionalInt;
import org.apache.kafka.common.message.JoinGroupRequestData;
import org.apache.kafka.common.message.OffsetCommitRequestData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.ControlLaneReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.NativeConsumerReport;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/**
 * Source verification of the classic group-member operation kinds: the real Kafka consumer inside {@link KafkaActorSession}
 * subscribes, joins and fetches against a {@link FakeBroker} that behaves as a one-member group coordinator and partition leader
 * ({@link ConsumerPeer}). Each kind is judged on the request the client sent and on the receipt the session reports; a peer that
 * withholds the effect (no assignment, no records, a refused commit, no error) must leave the receipt showing that, never a pass.
 */
class GroupMemberSourceVerificationTest {
    private static final String GROUP = "g";

    private static SourceHarness harness(List<Action> body) throws Exception {
        var actions = new java.util.ArrayList<Action>();
        actions.add(new Open("c"));
        actions.addAll(body);
        actions.add(new Close("c"));
        return new SourceHarness(List.of(Actor.timedConsumer("c", GROUP, 10_000, 100)), actions);
    }

    private static <T extends NativeConsumerReport.Receipt> T polled(SourceHarness h, ActionId id, Class<T> type) {
        return h.report(NativeConsumerReport.class).receipts().stream().filter(r -> type.isInstance(r) && receiptAction(r).equals(id)).map(type::cast).findFirst()
                .orElseThrow(() -> new AssertionError("no " + type.getSimpleName() + " receipt for " + id));
    }

    private static ActionId receiptAction(NativeConsumerReport.Receipt r) {
        if (r instanceof NativeConsumerReport.Commit c) return c.action();
        if (r instanceof NativeConsumerReport.Errors e) return e.action();
        throw new IllegalArgumentException(String.valueOf(r));
    }

    private static <T extends ControlLaneReport.Receipt> T control(SourceHarness h, ActionId id, Class<T> type) {
        return h.report(ControlLaneReport.class).receipts().stream().filter(r -> type.isInstance(r) && actionOf(r).equals(id)).map(type::cast).findFirst()
                .orElseThrow(() -> new AssertionError("no " + type.getSimpleName() + " receipt for " + id));
    }

    private static ActionId actionOf(ControlLaneReport.Receipt r) {
        if (r instanceof ControlLaneReport.Assignment a) return a.action();
        if (r instanceof ControlLaneReport.PartitionBinding b) return b.action();
        if (r instanceof ControlLaneReport.Values v) return v.action();
        if (r instanceof ControlLaneReport.Revocations v) return v.action();
        throw new IllegalArgumentException(String.valueOf(r));
    }

    @Test @SourceVerifies({AwaitAssignment.class, BindPartition.class})
    void theMemberJoinsTheGroupAndReportsTheAssignmentItWasGivenAndTheBindingToIt() throws Exception {
        try (var h = harness(List.of(new AwaitAssignment(List.of("c"), 1, 5_000), new BindPartition("c", "bound")))) {
            new ConsumerPeer(h.broker, SourceHarness.TOPIC);
            h.run(new Open("c"));
            var assigned = h.run(new AwaitAssignment(List.of("c"), 1, 5_000));
            var bound = h.run(new BindPartition("c", "bound"));
            h.run(new Close("c"));
            var joins = h.broker.requests(ApiKeys.JOIN_GROUP).stream().map(r -> (JoinGroupRequestData) r.body()).toList();
            assertTrue(joins.stream().allMatch(j -> j.groupId().equals(GROUP) && j.protocolType().equals("consumer")), String.valueOf(joins));
            assertFalse(h.broker.requests(ApiKeys.SYNC_GROUP).isEmpty(), "the member never completed the group join");
            assertEquals(List.of(new ControlLaneReport.Member("c", List.of(0))), control(h, assigned, ControlLaneReport.Assignment.class).members());
            var binding = control(h, bound, ControlLaneReport.PartitionBinding.class);
            assertEquals("bound", binding.name());
            assertEquals(List.of(0), binding.owned());
        }
    }

    @Test @SourceVerifies(AwaitAssignment.class)
    void aCoordinatorThatAssignsNothingLeavesTheReportedAssignmentEmpty() throws Exception {
        try (var h = harness(List.of(new AwaitAssignment(List.of("c"), 1, 400)))) {
            new ConsumerPeer(h.broker, SourceHarness.TOPIC).assignNothing();
            h.run(new Open("c"));
            var assigned = h.run(new AwaitAssignment(List.of("c"), 1, 400));
            h.run(new Close("c"));
            assertEquals(List.of(new ControlLaneReport.Member("c", List.of())), control(h, assigned, ControlLaneReport.Assignment.class).members());
        }
    }

    @Test @SourceVerifies(AwaitValues.class)
    void theMemberFetchesTheAssignedPartitionAndReportsTheValuesItReceivedNotTheOnesAwaited() throws Exception {
        try (var h = harness(List.of(new AwaitValues("c", List.of("a", "b"), 5_000), new AwaitValues("c", List.of("never"), 300)))) {
            new ConsumerPeer(h.broker, SourceHarness.TOPIC).append(0, "a", "b");
            h.run(new Open("c"));
            var got = h.run(new AwaitValues("c", List.of("a", "b"), 5_000));
            var absent = h.run(new AwaitValues("c", List.of("never"), 300));
            h.run(new Close("c"));
            assertFalse(h.broker.requests(ApiKeys.FETCH).isEmpty(), "the member never fetched");
            var values = control(h, got, ControlLaneReport.Values.class);
            assertEquals(List.of("a", "b"), values.values());
            assertTrue(values.errors().isEmpty(), String.valueOf(values.errors()));
            // the awaited value never existed at the peer: the receipt is what was received, and it does not contain it
            var unmet = control(h, absent, ControlLaneReport.Values.class);
            assertFalse(unmet.values().contains("never"), String.valueOf(unmet.values()));
            assertEquals(List.of("a", "b"), unmet.values());
        }
    }

    @Test @SourceVerifies(CommitConsumed.class)
    void committingConsumedSendsAnOffsetCommitForTheNextOffsetOfWhatTheMemberConsumed() throws Exception {
        try (var h = harness(List.of(new AwaitValues("c", List.of("a", "b"), 5_000), new CommitConsumed("c", 5_000)))) {
            var peer = new ConsumerPeer(h.broker, SourceHarness.TOPIC).append(0, "a", "b");
            h.run(new Open("c"));
            h.run(new AwaitValues("c", List.of("a", "b"), 5_000));
            var committed = h.run(new CommitConsumed("c", 5_000));
            h.run(new Close("c"));
            assertEquals(List.of(new ConsumerPeer.Commit(GROUP, 0, 2)), peer.commits());
            var asked = (OffsetCommitRequestData) h.broker.requests(ApiKeys.OFFSET_COMMIT).get(0).body();
            assertEquals(GROUP, asked.groupId());
            assertEquals("c", polled(h, committed, NativeConsumerReport.Commit.class).actor());
        }
    }

    @Test @SourceVerifies(CommitConsumed.class)
    void aRefusedCommitIsNotReportedAsCommitted() throws Exception {
        try (var h = harness(List.of(new AwaitValues("c", List.of("a"), 5_000), new CommitConsumed("c", 2_000)))) {
            var peer = new ConsumerPeer(h.broker, SourceHarness.TOPIC).append(0, "a");
            peer.refuseCommitsWith(Errors.GROUP_AUTHORIZATION_FAILED);
            h.run(new Open("c"));
            h.run(new AwaitValues("c", List.of("a"), 5_000));
            assertThrows(Exception.class, () -> h.run(new CommitConsumed("c", 2_000)));
            h.run(new Close("c"));
            assertFalse(peer.commits().isEmpty(), "the commit never reached the peer");
            assertTrue(h.session.reports().stream().noneMatch(r -> r instanceof NativeConsumerReport n && n.receipts().stream().anyMatch(x -> x instanceof NativeConsumerReport.Commit)));
        }
    }

    @Test @SourceVerifies(CheckConsumerErrors.class)
    void theErrorsTheClientSurfacedAreReportedWithTheKafkaCodeTheyMapTo() throws Exception {
        try (var h = harness(List.of(new CheckConsumerErrors("c", OptionalInt.of(Errors.TOPIC_AUTHORIZATION_FAILED.code()), true, 5_000)))) {
            new ConsumerPeer(h.broker, SourceHarness.TOPIC).failFetchesWith(Errors.TOPIC_AUTHORIZATION_FAILED);
            h.run(new Open("c"));
            var checked = h.run(new CheckConsumerErrors("c", OptionalInt.of(Errors.TOPIC_AUTHORIZATION_FAILED.code()), true, 5_000));
            h.run(new Close("c"));
            var errors = polled(h, checked, NativeConsumerReport.Errors.class).errors();
            assertTrue(errors.stream().anyMatch(e -> e.kafkaCode().orElse(-1) == Errors.TOPIC_AUTHORIZATION_FAILED.code() && e.retriable().equals(java.util.Optional.of(false))), String.valueOf(errors));
        }
    }

    @Test @SourceVerifies(CheckConsumerErrors.class)
    void aHealthyPeerYieldsNoErrorEvenWhenOneIsAwaited() throws Exception {
        try (var h = harness(List.of(new CheckConsumerErrors("c", OptionalInt.of(Errors.TOPIC_AUTHORIZATION_FAILED.code()), true, 400)))) {
            new ConsumerPeer(h.broker, SourceHarness.TOPIC).append(0, "a");
            h.run(new Open("c"));
            var checked = h.run(new CheckConsumerErrors("c", OptionalInt.of(Errors.TOPIC_AUTHORIZATION_FAILED.code()), true, 400));
            h.run(new Close("c"));
            assertTrue(polled(h, checked, NativeConsumerReport.Errors.class).errors().isEmpty());
        }
    }

    @Test @SourceVerifies(CheckRevocations.class)
    void aRebalanceTheCoordinatorForcesIsReportedAsTheRevocationTheMemberWasGiven() throws Exception {
        try (var h = harness(List.of(new AwaitAssignment(List.of("c"), 1, 5_000), new CheckRevocations("c"), new CheckRevocations("c")))) {
            var peer = new ConsumerPeer(h.broker, SourceHarness.TOPIC);
            h.run(new Open("c"));
            h.run(new AwaitAssignment(List.of("c"), 1, 5_000));
            var before = h.run(new CheckRevocations("c"));
            // a member-id-required answer and the first join precede the rejoin the rebalance causes
            peer.rebalanceOnNextHeartbeat();
            h.broker.awaitRequests(ApiKeys.JOIN_GROUP, 3);
            var after = h.run(new CheckRevocations("c"));
            h.run(new Close("c"));
            assertEquals(List.of(), control(h, before, ControlLaneReport.Revocations.class).events());
            assertEquals(List.of(List.of(0)), control(h, after, ControlLaneReport.Revocations.class).events());
        }
    }
}
