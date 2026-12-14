// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.OptionalInt;
import java.util.concurrent.CountDownLatch;
import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.message.ProduceResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.OutstandingRequestReport;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/**
 * Source verification of the raw-produce kinds: a native producer actor opened beside a bootstrap connection that only learns the
 * leader, one raw Produce on a connection of its own while the actor returns, its completion, and the check of how the connection
 * ended. The fake peer holds the answer on a latch so the request is outstanding by an observed state, not by elapsed time; what ended
 * the request (an answer, or the peer closing the connection) is the receipt, and an answer that is no timeout leaves no receipt.
 */
class RawProduceSourceVerificationTest {
    private static final List<Action> OPEN_CLOSE = List.of(new OpenRawProducer("p"), new Close("p"));

    private static SourceHarness raw() throws Exception { return new SourceHarness(List.of(Actor.producer("p", 1)), OPEN_CLOSE); }

    /** Holds every Produce until released, then answers it with this error. */
    private static CountDownLatch holdThenAnswer(SourceHarness h, Errors error) {
        var release = new CountDownLatch(1);
        h.broker.on(ApiKeys.PRODUCE, received -> {
            try { release.await(); } catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
            var data = new ProduceResponseData();
            for (var topic : ((ProduceRequestData) received.body()).topicData()) {
                var answer = new ProduceResponseData.TopicProduceResponse().setName(topic.name());
                for (var partition : topic.partitionData())
                    answer.partitionResponses().add(new ProduceResponseData.PartitionProduceResponse().setIndex(partition.index()).setErrorCode(error.code()).setBaseOffset(-1));
                data.responses().add(answer);
            }
            return data;
        });
        return release;
    }

    @Test @SourceVerifies({OpenRawProducer.class, StartRawProduce.class, AwaitRawProduce.class, CheckRawConnection.class})
    void aRawProduceIsSentOnItsOwnConnectionToTheLeaderStaysOutstandingWhileThePeerHoldsAndTheBrokersTimeoutAnswerIsTheReceiptOnAnUnbrokenConnection() throws Exception {
        try (var h = raw()) {
            var release = holdThenAnswer(h, Errors.REQUEST_TIMED_OUT);
            h.run(new OpenRawProducer("p"));
            h.broker.awaitConnections(1);
            var start = h.run(new StartRawProduce("p", 0, "raw-value", 1_000, 5_000));
            // the actor returned while the peer holds its answer: the request is outstanding, and that is the state the next steps rely on
            h.broker.awaitRequests(ApiKeys.PRODUCE, 1);
            h.broker.awaitConnections(2);
            release.countDown();
            h.run(new AwaitRawProduce("p", new ActionRef(start), 1_000));
            h.run(new CheckRawConnection("p", new ActionRef(start)));
            h.run(new Close("p"));
            assertEquals(1, h.broker.requests(ApiKeys.PRODUCE).size());
            var sent = h.broker.requests(ApiKeys.PRODUCE).get(0);
            assertEquals(7, sent.version(), "the raw Produce is the exact v7");
            var body = (ProduceRequestData) sent.body();
            assertEquals(-1, body.acks());
            assertEquals(1_000, body.timeoutMs(), "the broker is told to give up after the request interval, not the socket bound");
            assertEquals(SourceHarness.TOPIC, body.topicData().iterator().next().name());
            assertEquals(0, body.topicData().iterator().next().partitionData().get(0).index());
            assertEquals(List.of("raw-value"), h.producedValues());
            var receipt = h.report(OutstandingRequestReport.class).raw("p", new ActionRef(start));
            assertEquals(OptionalInt.of(Errors.REQUEST_TIMED_OUT.code()), receipt.responseError());
            assertTrue(!receipt.peerClosed() && receipt.before() == 0 && receipt.observed() == 0 && receipt.after() == 0, "the response branch left the connection unbroken: " + receipt);
        }
    }

    @Test @SourceVerifies({StartRawProduce.class, AwaitRawProduce.class, CheckRawConnection.class})
    void aPeerThatEndsTheConnectionUnderTheOutstandingRequestIsCountedAsThePeersDisconnectAndNoResponseIsReported() throws Exception {
        try (var h = raw()) {
            h.broker.on(ApiKeys.PRODUCE, received -> { throw new FakeBroker.HangUp(); });
            h.run(new OpenRawProducer("p"));
            var start = h.run(new StartRawProduce("p", 0, "raw-value", 1_000, 5_000));
            h.run(new AwaitRawProduce("p", new ActionRef(start), 1_000));
            h.run(new CheckRawConnection("p", new ActionRef(start)));
            h.run(new Close("p"));
            var receipt = h.report(OutstandingRequestReport.class).raw("p", new ActionRef(start));
            assertTrue(receipt.responseError().isEmpty() && receipt.peerClosed(), String.valueOf(receipt));
            assertEquals(0, receipt.before());
            assertEquals(1, receipt.observed(), "the peer's close under the request was counted once");
            assertEquals(1, receipt.after());
        }
    }

    @Test @SourceVerifies({StartRawProduce.class, AwaitRawProduce.class, CheckRawConnection.class})
    void aBrokerThatAnswersTheRawProduceWithSuccessIsNotAReceiptBecauseTheRequestWasMeantToTimeOut() throws Exception {
        try (var h = raw()) {
            var release = holdThenAnswer(h, Errors.NONE);
            h.run(new OpenRawProducer("p"));
            var start = h.run(new StartRawProduce("p", 0, "raw-value", 1_000, 5_000));
            h.broker.awaitRequests(ApiKeys.PRODUCE, 1);
            release.countDown();
            h.run(new AwaitRawProduce("p", new ActionRef(start), 1_000));
            assertThrows(IllegalArgumentException.class, () -> h.run(new CheckRawConnection("p", new ActionRef(start))), "a successful append is not an outstanding-request outcome");
            h.run(new Close("p"));
            assertTrue(h.session.reports().stream().noneMatch(OutstandingRequestReport.class::isInstance), "no receipt was fabricated");
        }
    }
}
