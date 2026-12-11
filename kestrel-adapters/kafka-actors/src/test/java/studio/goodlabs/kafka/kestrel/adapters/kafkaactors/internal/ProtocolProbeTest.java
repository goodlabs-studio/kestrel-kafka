// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.kafka.UnknownBodyTag;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.ProbeRoute;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.ProtocolProbePair;

/** The probe sends the declared tag and only the cells it can build faithfully are admitted. */
class ProtocolProbeTest {
    private static final UnknownBodyTag TAG = new UnknownBodyTag(65000, "unknown-extension".getBytes(StandardCharsets.UTF_8));

    private static ProtocolProbePair cell(int api, int version, ProbeRoute route) {
        return new ProtocolProbePair("probe", api, version, route, "plain", "tagged", TAG, 1000);
    }

    @Test void theTwoBuiltCellsAreAdmitted() {
        assertThat(ProtocolProbe.problem(cell(0, 9, ProbeRoute.LEADER))).isEmpty();
        assertThat(ProtocolProbe.problem(cell(0, 12, ProbeRoute.LEADER))).isEmpty();
        assertThat(ProtocolProbe.problem(cell(18, 3, ProbeRoute.CONNECTION_LOCAL))).isEmpty();
    }

    @Test void everyOtherCellIsRefusedWithItsApiVersionAndRoute() {
        for (var other : new ProtocolProbePair[] {cell(0, 8, ProbeRoute.LEADER), cell(0, 13, ProbeRoute.LEADER), cell(0, 9, ProbeRoute.ANY_BROKER),
                cell(18, 2, ProbeRoute.CONNECTION_LOCAL), cell(18, 3, ProbeRoute.ANY_BROKER), cell(3, 12, ProbeRoute.ANY_BROKER), cell(8, 8, ProbeRoute.GROUP_COORDINATOR)}) {
            assertThat(ProtocolProbe.problem(other)).as(other.toString()).hasValueSatisfying(r -> assertThat(r)
                    .contains("API " + other.api() + " v" + other.version()).contains(other.route().name()));
        }
    }

    @Test void theTagIsOnTheWireAndChangesTheSerializedBody() {
        var plain = ProtocolProbe.apiVersions(3, null);
        var tagged = ProtocolProbe.apiVersions(3, TAG);
        assertThat(ProtocolProbe.digest(plain)).isNotEqualTo(ProtocolProbe.digest(tagged));
        var bytes = new byte[KafkaClientsCompat.serializedBody(tagged).remaining()];
        KafkaClientsCompat.serializedBody(tagged).get(bytes);
        assertThat(new String(bytes, StandardCharsets.ISO_8859_1)).contains("unknown-extension");
        var plainBytes = new byte[KafkaClientsCompat.serializedBody(plain).remaining()];
        KafkaClientsCompat.serializedBody(plain).get(plainBytes);
        assertThat(new String(plainBytes, StandardCharsets.ISO_8859_1)).doesNotContain("unknown-extension");
    }

    @Test void aTaggedProduceDiffersFromThePlainOneOnlyByTheTag() {
        var plain = ProtocolProbe.produce(cell(0, 9, ProbeRoute.LEADER), "plain", 7L, (short) 0, null);
        var tagged = ProtocolProbe.produce(cell(0, 9, ProbeRoute.LEADER), "plain", 7L, (short) 0, TAG);
        assertThat(ProtocolProbe.digest(plain)).isNotEqualTo(ProtocolProbe.digest(tagged));
        var untagged = ProtocolProbe.produce(cell(0, 9, ProbeRoute.LEADER), "plain", 7L, (short) 0, null);
        assertThat(ProtocolProbe.digest(untagged)).isEqualTo(ProtocolProbe.digest(plain));
    }

    @Test void aTagTheSchemaDefinesIsNotAnUnknownExtensionOfThatRequest() {
        // Fetch v12 defines tag 0 (the cluster ID): carrying it there is not an unknown extension, it is consumed by its field.
        var defined = new UnknownBodyTag(0, new byte[] {4, 'a', 'b', 'c'});
        assertThat(ProtocolProbe.isUnknownAt(org.apache.kafka.common.protocol.ApiKeys.FETCH, (short) 12, defined)).isFalse();
        assertThat(ProtocolProbe.isUnknownAt(org.apache.kafka.common.protocol.ApiKeys.FETCH, (short) 12, TAG)).isTrue();
    }

    @Test void theExactIdAndBinaryPayloadAreCarriedByTheBuiltCellsWithinTheCodecsRange() {
        var produce = org.apache.kafka.common.protocol.ApiKeys.PRODUCE;
        var apiVersions = org.apache.kafka.common.protocol.ApiKeys.API_VERSIONS;
        for (var tag : new UnknownBodyTag[] {new UnknownBodyTag(0, new byte[0]), new UnknownBodyTag(1, new byte[128]),
                new UnknownBodyTag(2_147_483_646L, new byte[] {0, -1, 3}), new UnknownBodyTag(65000, new byte[] {-128, 127})}) {
            assertThat(ProtocolProbe.isUnknownAt(produce, (short) 9, tag)).as(tag.toString()).isTrue();
            assertThat(ProtocolProbe.isUnknownAt(produce, (short) 12, tag)).as(tag.toString()).isTrue();
            assertThat(ProtocolProbe.isUnknownAt(apiVersions, (short) 3, tag)).as(tag.toString()).isTrue();
        }
    }

    @Test void anIdTheCodecCannotCarryExactlyIsRefusedAtAdmissionNeverSentAsSomethingElse() {
        // The pinned client codec writes unknown tags through a signed int and stops at Integer.MAX_VALUE: IDs from 2^31-1 up are not carried.
        for (long id : new long[] {2_147_483_647L, 2_147_483_648L, 4_000_000_000L, 0xFFFF_FFFFL}) {
            var tag = new UnknownBodyTag(id, new byte[] {1, 2, 3});
            assertThat(ProtocolProbe.isUnknownAt(org.apache.kafka.common.protocol.ApiKeys.PRODUCE, (short) 9, tag)).as("id " + id).isFalse();
            var cell = new ProtocolProbePair("probe", 0, 9, ProbeRoute.LEADER, "plain", "tagged", tag, 1000);
            assertThat(ProtocolProbe.problem(cell)).as("id " + id).hasValueSatisfying(r -> assertThat(r).contains("tag " + id).contains("API 0 v9"));
        }
    }

    @Test void aSpentBudgetAfterTheSocketOpensStillClosesTheSocket() throws Exception {
        try (var server = new java.net.ServerSocket(0, 1, java.net.InetAddress.getLoopbackAddress())) {
            var calls = new java.util.concurrent.atomic.AtomicInteger();
            // the budget is whole when the socket opens and spent when the handshake needs what is left of it
            var budget = new KafkaActorSession.Deadline(1_000, () -> calls.incrementAndGet() <= 2 ? 0L : java.util.concurrent.TimeUnit.SECONDS.toNanos(10));
            var address = "127.0.0.1:" + server.getLocalPort();
            var failure = new java.util.concurrent.atomic.AtomicReference<Throwable>();
            var client = new Thread(() -> {
                try { ProtocolProbe.handshaken(address, budget); } catch (Throwable t) { failure.set(t); }
            });
            client.start();
            server.setSoTimeout(10_000); // a regression that never connects fails here instead of hanging
            try (var accepted = server.accept()) {
                accepted.setSoTimeout(10_000);
                assertThat(accepted.getInputStream().read()).as("the peer sees the connection closed, not left open").isEqualTo(-1);
            }
            client.join(10_000);
            assertThat(failure.get()).isInstanceOf(java.util.concurrent.TimeoutException.class);
        }
    }
}
