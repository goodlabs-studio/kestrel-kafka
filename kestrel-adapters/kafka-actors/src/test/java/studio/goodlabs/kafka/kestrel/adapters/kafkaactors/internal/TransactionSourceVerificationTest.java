// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.apache.kafka.common.message.EndTxnRequestData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProducerOutcomeReport;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Record;

/**
 * Source verification of the native transaction operation kinds, through {@link KafkaActorSession} (the real transactional Kafka
 * producer inside it) against a {@link FakeBroker} that plays the transaction coordinator. These establish that the executor
 * implements the kinds, not that admission lets a plan through nor that a distributed artifact ran one against a real backend.
 */
class TransactionSourceVerificationTest {
    private static Record record(String value) { return new Record(new Fixed(0), value, "k-" + value); }
    private static final List<Actor> ACTORS = List.of(Actor.transactionalProducer("t", "txn-1"));
    private static final List<Action> OPEN_CLOSE = List.of(new Open("t"), new Close("t"));

    private static boolean committed(SourceHarness h) {
        var ends = h.broker.requests(ApiKeys.END_TXN);
        assertEquals(1, ends.size(), "exactly one EndTxn reached the coordinator");
        return ((EndTxnRequestData) ends.get(0).body()).committed();
    }

    @Test @SourceVerifies({BeginTransaction.class, EndTransaction.class})
    void beginInitializesTheIdentityAndEndCommitsItReportingTheIdentityTheClientHolds() throws Exception {
        try (var h = new SourceHarness(ACTORS, OPEN_CLOSE).transactional()) {
            h.run(new Open("t"));
            var began = h.run(new BeginTransaction("t"));
            h.run(new Produce("t", List.of(record("a")), 5_000));
            var ended = h.run(new EndTransaction("t", true, 5_000, 0));
            h.run(new Close("t"));
            assertEquals(1, h.broker.requests(ApiKeys.INIT_PRODUCER_ID).size());
            assertTrue(committed(h));
            var receipts = h.report(ClientOperationReport.class).receipts();
            var b = (ClientOperationReport.Began) receipts.stream().filter(r -> r.action().equals(began)).findFirst().orElseThrow();
            assertEquals("", b.error());
            assertEquals(SourceHarness.PRODUCER_ID, b.identity().orElseThrow().producerId());
            var e = (ClientOperationReport.Ended) receipts.stream().filter(r -> r.action().equals(ended)).findFirst().orElseThrow();
            assertTrue(e.commit() && e.error().isEmpty(), String.valueOf(e));
        }
    }

    @Test @SourceVerifies(EndTransaction.class)
    void endWithoutCommitAbortsTheTransaction() throws Exception {
        try (var h = new SourceHarness(ACTORS, OPEN_CLOSE).transactional()) {
            h.run(new Open("t"));
            h.run(new BeginTransaction("t"));
            h.run(new Produce("t", List.of(record("a")), 5_000));
            var ended = h.run(new EndTransaction("t", false, 5_000, 0));
            h.run(new Close("t"));
            assertTrue(!committed(h), "the EndTxn asked for an abort");
            var e = (ClientOperationReport.Ended) h.report(ClientOperationReport.class).receipts().stream().filter(r -> r.action().equals(ended)).findFirst().orElseThrow();
            assertTrue(!e.commit() && e.error().isEmpty(), String.valueOf(e));
        }
    }

    @Test @SourceVerifies({CommitAttempt.class, AbandonTransaction.class})
    void aCommitAttemptReportsTheCoordinatorsRefusalWithItsKafkaCodeAndAbandonDisposesOfTheProducer() throws Exception {
        try (var h = new SourceHarness(ACTORS, List.of(new Open("t"), new BeginTransaction("t"), new Produce("t", List.of(record("a")), 5_000), new CommitAttempt("t", 5_000), new AbandonTransaction("t", false, 1_000))).transactional().endTxn(Errors.PRODUCER_FENCED)) {
            h.run(new Open("t"));
            h.run(new BeginTransaction("t"));
            h.run(new Produce("t", List.of(record("a")), 5_000));
            var attempt = h.run(new CommitAttempt("t", 5_000));
            var abandoned = h.run(new AbandonTransaction("t", false, 1_000));
            var commit = (ProducerOutcomeReport.CommitAttempt) h.report(ProducerOutcomeReport.class).receipts().stream().filter(r -> r.action().equals(attempt)).findFirst().orElseThrow();
            assertTrue(commit.error().endsWith("ProducerFencedException"), String.valueOf(commit));
            assertEquals(Errors.PRODUCER_FENCED.code(), commit.kafkaCode().orElseThrow());
            var gone = (ClientOperationReport.Abandoned) h.report(ClientOperationReport.class).receipts().stream().filter(r -> r.action().equals(abandoned)).findFirst().orElseThrow();
            assertTrue(!gone.abortAttempted() && gone.abortError().isEmpty(), String.valueOf(gone));
            assertEquals(1, h.broker.requests(ApiKeys.END_TXN).size(), "abandonment without an abort sends no second EndTxn");
        }
    }
}
