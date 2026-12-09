// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.net.SocketTimeoutException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.common.message.ProduceResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** How one raw Produce ended is classified from what the connection actually did; a close this side causes is never the peer's. */
class RawProducerTest {
    private ScriptedBroker broker;
    private RawProducer raw;
    private WireConnection leader;

    /** The bootstrap connection is only held; the kernel completes its connect without anyone accepting it. */
    private java.net.ServerSocket idle;

    private RawProducer producer() throws IOException {
        idle = new java.net.ServerSocket(0, 1, java.net.InetAddress.getLoopbackAddress());
        raw = new RawProducer(WireConnection.open("127.0.0.1:" + idle.getLocalPort(), 5_000));
        leader = raw.connectTo(broker.address(), 5_000);
        return raw;
    }
    @AfterEach void release() throws Exception {
        if (raw != null) raw.close();
        if (idle != null) idle.close();
        if (broker != null) broker.close();
    }
    private static ProduceResponseData answer(String topic, int partition, int error) {
        var data = new ProduceResponseData();
        data.responses().add(new ProduceResponseData.TopicProduceResponse().setName(topic).setPartitionResponses(
                java.util.List.of(new ProduceResponseData.PartitionProduceResponse().setIndex(partition).setErrorCode((short) error))));
        return data;
    }

    @Test void aPeerThatEndsTheConnectionUnderTheRequestIsCountedOnce() throws Exception {
        broker = new ScriptedBroker().endConnectionOn(ApiKeys.PRODUCE);
        var outcome = producer().produce(leader, "t", 0, "A", 2_000, 5_000);
        assertThat(outcome.peerClosed()).isTrue();
        assertThat(outcome.responseError()).isEmpty();
        assertThat(outcome.disconnectsBefore()).isZero();
        assertThat(outcome.disconnectsObserved()).isEqualTo(1);
        assertThat(raw.disconnects()).isEqualTo(1);
    }

    @Test void aResponseIsReportedWithItsErrorAndCountsNoDisconnect() throws Exception {
        broker = new ScriptedBroker().answer(ApiKeys.PRODUCE, answer("t", 0, 7));
        var outcome = producer().produce(leader, "t", 0, "A", 2_000, 5_000);
        assertThat(outcome.peerClosed()).isFalse();
        assertThat(outcome.responseError()).hasValue(7);
        assertThat(raw.disconnects()).isZero();
    }

    @Test void aRequestThatNeverEndsFailsAtItsBoundAndIsNeitherAResponseNorAPeerClose() throws Exception {
        broker = new ScriptedBroker().holdOn(ApiKeys.PRODUCE);
        var raw = producer();
        assertThatThrownBy(() -> raw.produce(leader, "t", 0, "A", 2_000, 300)).isInstanceOf(SocketTimeoutException.class);
        assertThat(raw.disconnects()).isZero();
    }

    @Test void aCloseThisSideCausesWhileTheRequestIsOutstandingIsNeverCountedAsThePeers() throws Exception {
        broker = new ScriptedBroker().holdOn(ApiKeys.PRODUCE);
        var raw = producer();
        var outstanding = CompletableFuture.supplyAsync(() -> {
            try { return raw.produce(leader, "t", 0, "A", 2_000, 60_000); }
            catch (IOException failure) { throw new java.io.UncheckedIOException(failure); }
        });
        assertThat(broker.requestSeen.await(15, TimeUnit.SECONDS)).as("the request reached the broker").isTrue();
        raw.cancel();
        assertThatThrownBy(() -> outstanding.get(15, TimeUnit.SECONDS)).hasRootCauseInstanceOf(IOException.class);
        assertThat(raw.disconnects()).isZero();
    }
}
