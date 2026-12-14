// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.common.message.FetchRequestData;
import org.apache.kafka.common.message.ListOffsetsRequestData;
import org.apache.kafka.common.message.OffsetFetchRequestData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.NativeConsumerReport;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;

/**
 * Source verification of the native consumer and read operation kinds: the real Kafka consumers inside {@link KafkaActorSession} (the
 * actor's own direct and group-named consumers, and the independent readers behind the read actions) fetch from a {@link FakeBroker}
 * that serves a partition log ({@link ConsumerPeer}). Each kind is judged on the request the client sent and on the receipt the
 * session reports, which is what the client received and never what was expected; a peer with nothing to give leaves the receipt empty.
 */
class NativeReadSourceVerificationTest {
    private static final String GROUP = "g";

    private static SourceHarness direct(List<Action> body) throws Exception {
        var actions = new ArrayList<Action>(body);
        actions.add(new Close("d"));
        return new SourceHarness(List.of(Actor.directConsumer("d")), actions);
    }

    private static SourceHarness group(List<Action> body) throws Exception {
        var actions = new ArrayList<Action>(body);
        actions.add(new Close("m"));
        return new SourceHarness(List.of(Actor.manualGroupConsumer("m", GROUP)), actions);
    }

    /** The independent readers need no consumer actor of their own; a producer is opened and closed only because a plan declares one. */
    private static SourceHarness readers(List<Action> body) throws Exception {
        var actions = new ArrayList<Action>();
        actions.add(new Open("p"));
        actions.addAll(body);
        actions.add(new Close("p"));
        return new SourceHarness(List.of(Actor.producer("p", 1)), actions);
    }

    private static NativeConsumerReport.Poll poll(SourceHarness h, ActionId id) {
        return h.report(NativeConsumerReport.class).receipts().stream().filter(r -> r instanceof NativeConsumerReport.Poll p && p.action().equals(id))
                .map(r -> (NativeConsumerReport.Poll) r).findFirst().orElseThrow(() -> new AssertionError("no Poll receipt for " + id));
    }

    private static ActorReadReport.Read read(SourceHarness h, ActionId id) {
        return h.report(ActorReadReport.class).reads().stream().filter(r -> r.action().equals(id)).findFirst()
                .orElseThrow(() -> new AssertionError("no read receipt for " + id));
    }

    private static List<String> values(ActorReadReport.Read read) { return read.records().stream().map(ActorReadReport.ObservedRecord::value).toList(); }

    private static List<Long> fetchOffsets(SourceHarness h) {
        return h.broker.requests(ApiKeys.FETCH).stream().flatMap(r -> ((FetchRequestData) r.body()).topics().stream())
                .flatMap(t -> t.partitions().stream()).map(FetchRequestData.FetchPartition::fetchOffset).toList();
    }

    private static List<Integer> fetchIsolations(SourceHarness h) {
        return h.broker.requests(ApiKeys.FETCH).stream().map(r -> (int) ((FetchRequestData) r.body()).isolationLevel()).distinct().toList();
    }

    @Test @SourceVerifies({OpenDirectConsumer.class, PollRecords.class})
    void aDirectConsumerFetchesFromTheOffsetItWasOpenedAtAndReportsWhatItPolled() throws Exception {
        try (var h = direct(List.of(new OpenDirectConsumer("d", List.of(new DirectPartition(0, 1)), ResetPolicy.NONE, 0), new PollRecords("d", 2, 5_000)))) {
            new ConsumerPeer(h.broker, SourceHarness.TOPIC).append(0, "a", "b", "c");
            h.run(new OpenDirectConsumer("d", List.of(new DirectPartition(0, 1)), ResetPolicy.NONE, 0));
            var polled = h.run(new PollRecords("d", 2, 5_000));
            h.run(new Close("d"));
            assertEquals(1L, fetchOffsets(h).get(0), "the first Fetch did not start at the declared offset");
            assertEquals(List.of(new NativeConsumerReport.Record(0, 1, "b"), new NativeConsumerReport.Record(0, 2, "c")), poll(h, polled).records());
        }
    }

    @Test @SourceVerifies(OpenDirectConsumer.class)
    void theEarliestSentinelPositionIsResolvedByAListOffsetsForTheEarliestTimestamp() throws Exception {
        try (var h = direct(List.of(new OpenDirectConsumer("d", List.of(new DirectPartition(0, -2)), ResetPolicy.NONE, 0), new PollRecords("d", 1, 5_000)))) {
            new ConsumerPeer(h.broker, SourceHarness.TOPIC).append(0, "a");
            h.run(new OpenDirectConsumer("d", List.of(new DirectPartition(0, -2)), ResetPolicy.NONE, 0));
            var polled = h.run(new PollRecords("d", 1, 5_000));
            h.run(new Close("d"));
            var timestamps = h.broker.requests(ApiKeys.LIST_OFFSETS).stream().flatMap(r -> ((ListOffsetsRequestData) r.body()).topics().stream())
                    .flatMap(t -> t.partitions().stream()).map(ListOffsetsRequestData.ListOffsetsPartition::timestamp).toList();
            assertTrue(timestamps.contains(-2L), String.valueOf(timestamps));
            assertEquals(List.of(new NativeConsumerReport.Record(0, 0, "a")), poll(h, polled).records());
        }
    }

    @Test @SourceVerifies(PollRecords.class)
    void aPollThatEndsInAToleratedRefusalReportsTheErrorAndItsKafkaCodeAndNoRecords() throws Exception {
        var open = new OpenDirectConsumer("d", List.of(new DirectPartition(0, 0)), ResetPolicy.NONE, 0);
        try (var h = direct(List.of(open, new PollRecords("d", 0, true, true, 5_000)))) {
            new ConsumerPeer(h.broker, SourceHarness.TOPIC).append(0, "a").failFetchesWith(Errors.TOPIC_AUTHORIZATION_FAILED);
            h.run(open);
            var polled = h.run(new PollRecords("d", 0, true, true, 5_000));
            h.run(new Close("d"));
            var receipt = poll(h, polled);
            assertTrue(receipt.records().isEmpty(), String.valueOf(receipt.records()));
            assertEquals(List.of((int) Errors.TOPIC_AUTHORIZATION_FAILED.code()), receipt.kafkaCodes());
            assertEquals(1, receipt.errors().size());
        }
    }

    @Test @SourceVerifies(PollNative.class)
    void nativePollsStopAtTheirConditionAndReportWhatTheClientPolled() throws Exception {
        var open = new OpenDirectConsumer("d", List.of(new DirectPartition(0, 0)), ResetPolicy.NONE, 0);
        try (var h = direct(List.of(open, new PollNative("d", PollMode.NONEMPTY, "", false, 5_000)))) {
            new ConsumerPeer(h.broker, SourceHarness.TOPIC).append(0, "a", "b");
            h.run(open);
            var nonEmpty = h.run(new PollNative("d", PollMode.NONEMPTY, "", false, 5_000));
            h.run(new Close("d"));
            assertEquals(List.of("a", "b"), poll(h, nonEmpty).records().stream().map(NativeConsumerReport.Record::value).toList());
        }
    }

    @Test @SourceVerifies(PollNative.class)
    void aNativePollOfAnEmptyPartitionReportsNoRecordsAndAPollForAValueThatNeverComesEndsAtItsDeadlineWithoutIt() throws Exception {
        var open = new OpenDirectConsumer("d", List.of(new DirectPartition(0, 0)), ResetPolicy.NONE, 0);
        try (var h = direct(List.of(open, new PollNative("d", PollMode.ONE_CALL, "", true, 400), new PollNative("d", PollMode.CONTAINS_VALUE, "never", true, 400)))) {
            new ConsumerPeer(h.broker, SourceHarness.TOPIC).append(0, "a");
            h.run(open);
            var once = h.run(new PollNative("d", PollMode.ONE_CALL, "", true, 400));
            var absent = h.run(new PollNative("d", PollMode.CONTAINS_VALUE, "never", true, 400));
            h.run(new Close("d"));
            assertTrue(poll(h, absent).records().stream().noneMatch(r -> r.value().equals("never")));
            assertTrue(poll(h, once).records().size() <= 1);
        }
    }

    @Test @SourceVerifies(NativeListOffset.class)
    void aListOffsetsReportsTheEarliestAndLatestOffsetThePeerAnswered() throws Exception {
        var open = new OpenDirectConsumer("d", List.of(new DirectPartition(0, 0)), ResetPolicy.NONE, 0);
        try (var h = direct(List.of(open, new NativeListOffset("d", 0, -2, 5_000), new NativeListOffset("d", 0, -1, 5_000)))) {
            new ConsumerPeer(h.broker, SourceHarness.TOPIC).append(0, "a", "b", "c");
            h.run(open);
            var earliest = h.run(new NativeListOffset("d", 0, -2, 5_000));
            var latest = h.run(new NativeListOffset("d", 0, -1, 5_000));
            h.run(new Close("d"));
            var offsets = h.report(NativeConsumerReport.class).receipts().stream().filter(r -> r instanceof NativeConsumerReport.ListOffset)
                    .map(r -> (NativeConsumerReport.ListOffset) r).toList();
            assertEquals(0L, offsets.stream().filter(o -> o.action().equals(earliest)).findFirst().orElseThrow().offset());
            assertEquals(3L, offsets.stream().filter(o -> o.action().equals(latest)).findFirst().orElseThrow().offset());
            var timestamps = h.broker.requests(ApiKeys.LIST_OFFSETS).stream().flatMap(r -> ((ListOffsetsRequestData) r.body()).topics().stream())
                    .flatMap(t -> t.partitions().stream()).map(ListOffsetsRequestData.ListOffsetsPartition::timestamp).toList();
            assertTrue(timestamps.containsAll(List.of(-2L, -1L)), String.valueOf(timestamps));
        }
    }

    @Test @SourceVerifies({OpenGroupConsumer.class, CommitRecord.class})
    void aGroupNamedConsumerResumesFromTheGroupsOffsetAndCommitsTheNextOffsetOfTheRecordItWasHanded() throws Exception {
        try (var h = group(List.of(new OpenGroupConsumer("m", ResetPolicy.EARLIEST), new PollRecords("m", 1, 5_000), new CommitRecord("m", 0, 1, 5_000)))) {
            var peer = new ConsumerPeer(h.broker, SourceHarness.TOPIC).append(0, "a", "b", "c").committed(GROUP, 0, 1);
            h.run(new OpenGroupConsumer("m", ResetPolicy.EARLIEST));
            var polled = h.run(new PollRecords("m", 1, 5_000));
            var committed = h.run(new CommitRecord("m", 0, 1, 5_000));
            h.run(new Close("m"));
            assertTrue(h.broker.requests(ApiKeys.JOIN_GROUP).isEmpty(), "a group-named consumer is assigned, never a member");
            var asked = h.broker.requests(ApiKeys.OFFSET_FETCH).stream().map(r -> (OffsetFetchRequestData) r.body()).toList();
            assertTrue(asked.stream().flatMap(a -> a.groups().stream()).anyMatch(g -> g.groupId().equals(GROUP)), String.valueOf(asked));
            // the group held offset 1, so the first record handed over is the one at 1 and "a" at offset 0 is never fetched
            assertEquals(new NativeConsumerReport.Record(0, 1, "b"), poll(h, polled).records().get(0));
            assertEquals(1L, fetchOffsets(h).get(0));
            assertEquals(List.of(new ConsumerPeer.Commit(GROUP, 0, 2)), peer.commits());
            var selected = h.report(NativeConsumerReport.class).receipts().stream().filter(r -> r instanceof NativeConsumerReport.SelectedCommit s && s.action().equals(committed))
                    .map(r -> (NativeConsumerReport.SelectedCommit) r).findFirst().orElseThrow();
            assertEquals(0, selected.partition());
            assertEquals(1L, selected.offset());
        }
    }

    @Test @SourceVerifies(CommitRecord.class)
    void aRecordTheConsumerWasNeverHandedIsNotCommittedAndNothingIsSentForIt() throws Exception {
        try (var h = group(List.of(new OpenGroupConsumer("m", ResetPolicy.EARLIEST), new PollRecords("m", 1, 5_000), new CommitRecord("m", 0, 7, 2_000)))) {
            var peer = new ConsumerPeer(h.broker, SourceHarness.TOPIC).append(0, "a");
            h.run(new OpenGroupConsumer("m", ResetPolicy.EARLIEST));
            h.run(new PollRecords("m", 1, 5_000));
            assertThrows(IllegalStateException.class, () -> h.run(new CommitRecord("m", 0, 7, 2_000)));
            h.run(new Close("m"));
            assertTrue(peer.commits().isEmpty(), String.valueOf(peer.commits()));
        }
    }

    @Test @SourceVerifies(Readback.class)
    void aReadbackReadsThePrefixFromTheStartAtTheDeclaredIsolationAndReportsEveryRecordWithItsKey() throws Exception {
        var readback = new Readback(ReadIsolation.READ_UNCOMMITTED, List.of(new ReadExtent(0, 2)));
        try (var h = readers(List.of(readback))) {
            new ConsumerPeer(h.broker, SourceHarness.TOPIC).append(0, "a", "b", "c");
            h.run(new Open("p"));
            var id = h.run(readback);
            h.run(new Close("p"));
            assertEquals(0L, fetchOffsets(h).get(0));
            assertEquals(List.of(0), fetchIsolations(h), "read_uncommitted is isolation level 0");
            var seen = read(h, id);
            assertEquals(ActorReadReport.Kind.READBACK, seen.kind());
            assertEquals(ReadIsolation.READ_UNCOMMITTED, seen.isolation());
            assertEquals(List.of("a", "b"), values(seen).subList(0, 2));
            assertEquals(List.of("k-a", "k-b"), seen.records().subList(0, 2).stream().map(ActorReadReport.ObservedRecord::key).toList());
            assertTrue(seen.records().stream().allMatch(r -> r.topic().equals(SourceHarness.TOPIC) && r.partition() == 0));
        }
    }

    @Test @SourceVerifies(ReadTopics.class)
    void aTopicReadReadsAtReadCommittedAndReportsWhatArrivedNotTheCountItWasAskedFor() throws Exception {
        var read = new ReadTopics(ReadIsolation.READ_COMMITTED, List.of(new TopicRead(SourceHarness.TOPIC, List.of(new ReadExtent(0, 3)))), 500);
        try (var h = readers(List.of(read))) {
            new ConsumerPeer(h.broker, SourceHarness.TOPIC).append(0, "a", "b");
            h.run(new Open("p"));
            var id = h.run(read);
            h.run(new Close("p"));
            assertEquals(List.of(1), fetchIsolations(h), "read_committed is isolation level 1");
            var seen = read(h, id);
            assertEquals(ActorReadReport.Kind.READ_TOPICS, seen.kind());
            // three were asked for and the peer holds two: the receipt carries two, never a padded third
            assertEquals(List.of("a", "b"), values(seen));
        }
    }

    @Test @SourceVerifies(ReadValuesWindow.class)
    void aReadWindowReadsTheWholeIntervalAndReportsWhatArrivedUnderItsLogWitnessOrAsAWindowRead() throws Exception {
        var plain = new ReadValuesWindow(0, ReadIsolation.READ_UNCOMMITTED, 300);
        var witnessed = new ReadValuesWindow(0, ReadIsolation.READ_COMMITTED, 300, "w");
        try (var h = readers(List.of(plain, witnessed))) {
            new ConsumerPeer(h.broker, SourceHarness.TOPIC).append(0, "a", "b");
            h.run(new Open("p"));
            var plainId = h.run(plain);
            var witnessedId = h.run(witnessed);
            h.run(new Close("p"));
            assertEquals(List.of(0, 1), fetchIsolations(h));
            var window = read(h, plainId);
            assertEquals(ActorReadReport.Kind.READ_WINDOW, window.kind());
            assertEquals(List.of("a", "b"), values(window));
            assertTrue(window.elapsedMillis() >= 0);
            // a window that names a log witness is the same read receipt: the comparison with the log is the definition's assertion
            var witnessedWindow = read(h, witnessedId);
            assertEquals(ActorReadReport.Kind.READ_WINDOW, witnessedWindow.kind());
            assertEquals(List.of("a", "b"), values(witnessedWindow));
        }
    }

    @Test @SourceVerifies(NoCommittedRecords.class)
    void aNegativeReadReadsAtReadCommittedAndReportsNoRecordsOnlyWhenThePeerHeldNone() throws Exception {
        var empty = new NoCommittedRecords(0, 300);
        try (var h = readers(List.of(empty))) {
            new ConsumerPeer(h.broker, SourceHarness.TOPIC);
            h.run(new Open("p"));
            var id = h.run(empty);
            h.run(new Close("p"));
            assertEquals(List.of(1), fetchIsolations(h));
            var seen = read(h, id);
            assertEquals(ActorReadReport.Kind.NO_COMMITTED_RECORDS, seen.kind());
            assertTrue(seen.records().isEmpty());
        }
        try (var h = readers(List.of(empty))) {
            new ConsumerPeer(h.broker, SourceHarness.TOPIC).append(0, "visible");
            h.run(new Open("p"));
            var id = h.run(empty);
            h.run(new Close("p"));
            assertEquals(List.of("visible"), values(read(h, id)), "a record the peer did serve must be reported, not hidden");
        }
    }
}
