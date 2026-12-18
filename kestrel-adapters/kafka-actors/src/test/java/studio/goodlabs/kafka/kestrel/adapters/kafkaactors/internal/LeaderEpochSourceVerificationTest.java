// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.MetadataRequestData;
import org.apache.kafka.common.message.OffsetForLeaderEpochRequestData;
import org.apache.kafka.common.message.OffsetForLeaderEpochResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.LeaderEpochReport;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/**
 * Source verification of the leader-epoch kinds: exact Metadata v12 and exact OffsetForLeaderEpoch v4 on the retained socket and on a
 * connection of their own, against a {@link FakeBroker} whose advertised leader epoch the test moves. The receipts are the client's
 * claims; a peer that advertises no leader, never advances the epoch, or errors must leave no capture or an error in the answer.
 */
class LeaderEpochSourceVerificationTest {
    private static List<Action> openClose(String... actors) {
        var actions = new ArrayList<Action>();
        for (var actor : actors) actions.add(new Open(actor));
        for (var actor : actors) actions.add(new Close(actor));
        return actions;
    }
    private static String hex(Uuid id) { return String.format("%016x%016x", id.getMostSignificantBits(), id.getLeastSignificantBits()); }

    @Test @SourceVerifies(CaptureLeaderEpoch.class)
    void aCaptureReadsTheAdvertisedLeaderAndEpochByExactMetadataAndALaterOneRecordsTheDeclaredAdvance() throws Exception {
        try (var h = new SourceHarness(List.of(Actor.wire("w")), openClose("w"))) {
            h.run(new Open("w"));
            var first = h.run(new CaptureLeaderEpoch("w", 0, Optional.empty(), 0, 5_000));
            h.broker.leaderEpochIs(1);
            var second = h.run(new CaptureLeaderEpoch("w", 0, Optional.of(new ActionRef(first)), 1, 5_000));
            h.run(new Close("w"));
            var requests = h.broker.requests(ApiKeys.METADATA);
            assertEquals(2, requests.size(), "each capture that found its epoch asked once");
            assertTrue(requests.stream().allMatch(r -> r.version() == 12), "an exact Metadata v12");
            var body = (MetadataRequestData) requests.get(0).body();
            assertEquals(List.of(SourceHarness.TOPIC), body.topics().stream().map(t -> t.name()).toList());
            assertTrue(!body.allowAutoTopicCreation());
            var report = h.report(LeaderEpochReport.class);
            assertEquals(new LeaderEpochReport.Capture("w", first, SourceHarness.TOPIC, 0, 0, 0, hex(h.broker.topicId())), report.capture("w", new ActionRef(first)));
            assertEquals(new LeaderEpochReport.Capture("w", second, SourceHarness.TOPIC, 0, 0, 1, hex(h.broker.topicId())), report.capture("w", new ActionRef(second)),
                    "the epoch the peer advertised, not the one the plan expected");
        }
    }

    @Test @SourceVerifies(CaptureLeaderEpoch.class)
    void aPeerThatAdvertisesNoLeaderOrNeverAdvancesTheEpochYieldsNoCaptureWithinTheBudget() throws Exception {
        try (var h = new SourceHarness(List.of(Actor.wire("w")), openClose("w"))) {
            h.run(new Open("w"));
            var first = h.run(new CaptureLeaderEpoch("w", 0, Optional.empty(), 0, 5_000));
            // the epoch stays where it was: the advance the plan declares never arrives, and the budget (the only elapsed interval) ends the wait
            assertThrows(TimeoutException.class, () -> h.run(new CaptureLeaderEpoch("w", 0, Optional.of(new ActionRef(first)), 1, 300)));
            // a partition with no advertised leader is no capture either
            h.broker.leaderIs(-1);
            assertThrows(TimeoutException.class, () -> h.run(new CaptureLeaderEpoch("w", 0, Optional.empty(), 0, 300)));
            h.run(new Close("w"));
            assertEquals(1, h.report(LeaderEpochReport.class).captures().size(), "only the capture that found a leader is reported");
        }
    }

    private static void answerEpochEnd(SourceHarness h, AtomicInteger served, Errors error) {
        h.broker.on(ApiKeys.OFFSET_FOR_LEADER_EPOCH, received -> {
            int answered = served.incrementAndGet();
            var data = new OffsetForLeaderEpochResponseData();
            for (var topic : ((OffsetForLeaderEpochRequestData) received.body()).topics()) {
                var result = new OffsetForLeaderEpochResponseData.OffsetForLeaderTopicResult().setTopic(topic.topic());
                for (var partition : topic.partitions())
                    result.partitions().add(new OffsetForLeaderEpochResponseData.EpochEndOffset().setPartition(partition.partition()).setErrorCode(error.code())
                            .setLeaderEpoch(error == Errors.NONE ? partition.leaderEpoch() : -1).setEndOffset(error == Errors.NONE ? (answered == 1 ? 5 : 7) : -1));
                data.topics().add(result);
            }
            return data;
        });
    }

    @Test @SourceVerifies(EpochEndOffset.class)
    void theEpochEndOffsetIsAskedOnTheRetainedRouteAndOnAFreshConnectionWithTheCapturedEpochsAndBothAnswersAreReported() throws Exception {
        try (var h = new SourceHarness(List.of(Actor.wire("w")), openClose("w"))) {
            var served = new AtomicInteger();
            answerEpochEnd(h, served, Errors.NONE);
            h.run(new Open("w"));
            var older = h.run(new CaptureLeaderEpoch("w", 0, Optional.empty(), 0, 5_000));
            h.broker.leaderEpochIs(1);
            var newer = h.run(new CaptureLeaderEpoch("w", 0, Optional.of(new ActionRef(older)), 1, 5_000));
            h.broker.awaitConnections(1);
            var query = h.run(new EpochEndOffset("w", 0, new ActionRef(newer), new ActionRef(older), 5_000));
            h.run(new Close("w"));
            h.broker.awaitConnections(2);
            assertEquals(2, h.broker.connections(), "the second request used a connection of its own to the advertised leader");
            var requests = h.broker.requests(ApiKeys.OFFSET_FOR_LEADER_EPOCH);
            assertEquals(2, requests.size());
            for (var request : requests) {
                assertEquals(4, request.version(), "an exact OffsetForLeaderEpoch v4");
                var body = (OffsetForLeaderEpochRequestData) request.body();
                assertEquals(-1, body.replicaId(), "the consumer form of the request names no replica");
                var partition = body.topics().iterator().next().partitions().get(0);
                assertEquals(SourceHarness.TOPIC, body.topics().iterator().next().topic());
                assertEquals(0, partition.partition());
                assertEquals(1, partition.currentLeaderEpoch(), "the epoch the newer capture observed");
                assertEquals(0, partition.leaderEpoch(), "the epoch the older capture observed is the one asked about");
            }
            var result = h.report(LeaderEpochReport.class).queries().get(0);
            assertEquals(query, result.action());
            assertEquals(1, result.currentEpoch());
            assertEquals(0, result.requestedEpoch());
            assertEquals(new LeaderEpochReport.Result(0, 0, 5), result.selected(), "the answer on the retained route");
            assertEquals(new LeaderEpochReport.Result(0, 0, 7), result.direct(), "the answer on the independent connection");
        }
    }

    @Test @SourceVerifies(EpochEndOffset.class)
    void aPeerThatRefusesTheQueryIsReportedWithItsCodeOnBothRoutesAndAnAnswerNamingNoPartitionLeavesNoQuery() throws Exception {
        try (var h = new SourceHarness(List.of(Actor.wire("w")), openClose("w"))) {
            answerEpochEnd(h, new AtomicInteger(), Errors.UNKNOWN_LEADER_EPOCH);
            h.run(new Open("w"));
            var capture = h.run(new CaptureLeaderEpoch("w", 0, Optional.empty(), 0, 5_000));
            var refused = h.run(new EpochEndOffset("w", 0, new ActionRef(capture), new ActionRef(capture), 5_000));
            h.broker.on(ApiKeys.OFFSET_FOR_LEADER_EPOCH, received -> new OffsetForLeaderEpochResponseData());
            assertThrows(IllegalStateException.class, () -> h.run(new EpochEndOffset("w", 0, new ActionRef(capture), new ActionRef(capture), 5_000)));
            h.run(new Close("w"));
            var queries = h.report(LeaderEpochReport.class).queries();
            assertEquals(1, queries.size());
            assertEquals(refused, queries.get(0).action());
            assertEquals(Errors.UNKNOWN_LEADER_EPOCH.code(), queries.get(0).selected().error());
            assertEquals(Errors.UNKNOWN_LEADER_EPOCH.code(), queries.get(0).direct().error());
        }
    }
}
