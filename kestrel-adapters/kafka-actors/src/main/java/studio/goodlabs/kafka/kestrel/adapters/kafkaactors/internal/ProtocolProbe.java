// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.ObjectSerializationCache;
import org.apache.kafka.common.protocol.types.RawTaggedField;
import org.apache.kafka.common.record.MemoryRecords;
import org.apache.kafka.common.record.RecordBatch;
import org.apache.kafka.common.record.SimpleRecord;
import org.apache.kafka.common.requests.AbstractRequest;
import org.apache.kafka.common.requests.ApiVersionsRequest;
import org.apache.kafka.common.requests.ApiVersionsResponse;
import org.apache.kafka.common.requests.ProduceRequest;
import org.apache.kafka.common.requests.ProduceResponse;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolProbeReport;
import studio.goodlabs.kafka.kestrel.domain.kafka.UnknownBodyTag;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.ProbeRoute;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.ProtocolProbePair;

/**
 * The paired exact-version probe: the same operation twice, on two independent namespaces, once with an unknown flexible-version body
 * tag. Each leg establishes its own transactional identity and group enrolment on a socket of its own, then sends the measured request
 * on a fresh connection that has made the ordinary ApiVersions handshake (or, for a connection-local API, none). The measured request
 * is sent once and never retried. The legs report what the client observed; whether the tag changed the outcome is decided by the
 * Java {@code ProtocolProbeOracle}, never here.
 *
 * <p>Only the cells this class can build faithfully are executed: Produce (API 0) at the flexible versions 9 to 12 on the partition
 * leader, and ApiVersions (API 18) at flexible version 3 or later on a fresh connection. {@link #problem} states why any other
 * cell is refused; no other API is approximated.
 */
final class ProtocolProbe {
    private static final String CLIENT = "kestrel-wire";
    private static final int PRODUCE = 0, API_VERSIONS = 18;
    private ProtocolProbe() {}

    /** Why this executor cannot run the declared probe cell faithfully; empty when it can. */
    static Optional<String> problem(ProtocolProbePair a) {
        boolean built = a.api() == PRODUCE && a.version() >= 9 && a.version() <= 12 && a.route() == ProbeRoute.LEADER
                || a.api() == API_VERSIONS && a.version() >= 3 && a.version() <= 4 && a.route() == ProbeRoute.CONNECTION_LOCAL;
        if (built && !isUnknownAt(ApiKeys.forId(a.api()), (short) a.version(), a.tag()))
            return Optional.of("protocol probe tag " + a.tag().id() + " is not carried as an unknown extension of API " + a.api() + " v" + a.version()
                    + " by the pinned client: the schema defines it, or the codec cannot carry its ID (it stops below 2^31-1) or payload exactly");
        if (built) return Optional.empty();
        return Optional.of("protocol probe of API " + a.api() + " v" + a.version() + " via " + a.route()
                + " (only Produce v9 to v12 on the leader and ApiVersions v3 to v4 on a fresh connection are built)");
    }

    /**
     * Whether {@code tag} is unknown to the request schema of {@code api} at {@code version} in the pinned client: a request carrying it is
     * serialized and parsed back, and the tag must come back as the one unknown tagged field with the exact unsigned ID and the exact
     * payload. A tag the schema defines is consumed by its field and never surfaces as unknown, so it is refused here, before anything is
     * provisioned; an ID or payload the codec cannot carry exactly is refused too. No schema is introspected beyond the pinned codec.
     */
    static boolean isUnknownAt(ApiKeys api, short version, UnknownBodyTag tag) {
        try {
            var sent = api.messageType.newRequest();
            sent.unknownTaggedFields().add(new RawTaggedField((int) tag.id(), tag.payload()));
            var cache = new ObjectSerializationCache();
            var buffer = ByteBuffer.allocate(sent.size(cache, version));
            sent.write(new ByteBufferAccessor(buffer), cache, version);
            buffer.flip();
            var received = api.messageType.newRequest();
            received.read(new ByteBufferAccessor(buffer), version);
            var unknown = received.unknownTaggedFields();
            return buffer.remaining() == 0 && unknown.size() == 1 && unknown.get(0).tag() == (int) tag.id()
                    && Arrays.equals(unknown.get(0).data(), tag.payload());
        } catch (RuntimeException notCarried) {
            return false;
        }
    }

    /** Run both legs of {@code a} from the retained bootstrap address; the plain leg first, then the tagged leg. */
    static ProtocolProbeReport.Receipt run(WireConnection bootstrap, ActionId ordinal, ProtocolProbePair a, KafkaActorSession.Deadline deadline) throws Exception {
        var plain = leg(bootstrap.address(), a, a.plainTopic(), false, deadline);
        var tagged = leg(bootstrap.address(), a, a.taggedTopic(), true, deadline);
        return new ProtocolProbeReport.Receipt(a.actor(), ordinal, plain, tagged);
    }

    private static ProtocolProbeReport.Leg leg(String bootstrap, ProtocolProbePair a, String topic, boolean tagged, KafkaActorSession.Deadline deadline) throws Exception {
        var group = topic + "-group";
        var transactionalId = topic + "-transaction";
        TransactionWire identity = null;
        try {
            var setup = WireConnection.open(bootstrap, deadline.millis());
            identity = new TransactionWire(transactionalId, topic, setup);
            var route = WireOperations.leaderRoute(setup, topic, 0, deadline.millis());
            int leader = route.broker();
            var topicId = route.topicId();
            var leaderAddress = route.address();
            if (identity.discover(deadline.millis()) != 0) throw new IllegalStateException("the transaction coordinator was not found for " + transactionalId);
            if (identity.init(3, 60_000, false, deadline.millis()) != 0) throw new IllegalStateException("no producer identity was issued for " + transactionalId);
            var enrolCodes = List.of(identity.enrol(deadline.millis()), identity.addOffsets(group, deadline.millis()));
            int broker;
            String endpoint;
            String digest;
            List<Integer> responseCodes;
            if (a.api() == PRODUCE) {
                broker = leader;
                endpoint = leaderAddress;
                try (var wire = handshaken(leaderAddress, deadline)) {
                    var request = produce(a, topic, identity.producerId(), identity.epoch(), tagged ? a.tag() : null);
                    digest = digest(request);
                    var response = wire.call(ProduceResponse.class, ApiKeys.PRODUCE, (short) a.version(), request, CLIENT, deadline.millis());
                    responseCodes = List.of(WireResponses.produce(response.data(), topic, 0));
                }
            } else {
                broker = -1;
                endpoint = bootstrap;
                try (var wire = WireConnection.open(bootstrap, deadline.millis())) {
                    var request = apiVersions(a.version(), tagged ? a.tag() : null);
                    digest = digest(request);
                    var response = wire.call(ApiVersionsResponse.class, ApiKeys.API_VERSIONS, (short) a.version(), request, CLIENT, deadline.millis());
                    responseCodes = List.of((int) response.data().errorCode());
                }
            }
            var commitCodes = List.of(identity.end(true, 0, 3, deadline.millis()));
            return new ProtocolProbeReport.Leg(a.api(), a.version(), topic, topicId, identity.producerId(), identity.epoch(), broker, endpoint,
                    tagged ? Optional.of(a.tag()) : Optional.empty(), digest, commitCodes, enrolCodes, responseCodes);
        } finally {
            if (identity != null) identity.close();
        }
    }

    /** One ApiVersions request at the stated version, optionally carrying the unknown body tag. */
    static AbstractRequest apiVersions(int version, UnknownBodyTag tag) {
        var request = new ApiVersionsRequest.Builder().build((short) version);
        if (tag != null) addTag(request.data().unknownTaggedFields(), tag);
        return request;
    }

    /** A fresh connection that has made the ordinary ApiVersions v3 exchange, as a client does before its first request. */
    static WireConnection handshaken(String address, KafkaActorSession.Deadline deadline) throws Exception {
        var wire = WireConnection.open(address, deadline.millis());
        try {
            var response = wire.call(ApiVersionsResponse.class, ApiKeys.API_VERSIONS, (short) 3, new ApiVersionsRequest.Builder(), CLIENT, deadline.millis());
            if (response.data().errorCode() != 0) throw new IllegalStateException("the handshake was refused with error " + response.data().errorCode());
            return wire;
        } catch (Exception failed) { // a spent budget or an interruption also leaves the socket with no owner but this method
            wire.close();
            throw failed;
        }
    }

    /** One transactional single-record Produce at the stated version with this leg's identity at sequence zero, optionally carrying the tag. */
    static AbstractRequest produce(ProtocolProbePair a, String topic, long producerId, short epoch, UnknownBodyTag tag) {
        var records = MemoryRecords.withTransactionalRecords(RecordBatch.CURRENT_MAGIC_VALUE, 0L, Compression.NONE, producerId, epoch, 0,
                RecordBatch.NO_PARTITION_LEADER_EPOCH, new SimpleRecord(("probe-" + topic).getBytes(StandardCharsets.UTF_8)));
        var data = new ProduceRequestData().setTransactionalId(topic + "-transaction").setAcks((short) -1).setTimeoutMs(a.timeoutMillis());
        data.topicData().add(new ProduceRequestData.TopicProduceData().setName(topic).setPartitionData(
                List.of(new ProduceRequestData.PartitionProduceData().setIndex(0).setRecords(records))));
        var request = ProduceRequest.forMagic(RecordBatch.CURRENT_MAGIC_VALUE, data).build((short) a.version());
        if (tag != null) addTag(request.data().unknownTaggedFields(), tag);
        return request;
    }

    private static void addTag(List<RawTaggedField> fields, UnknownBodyTag tag) {
        fields.add(new RawTaggedField((int) tag.id(), tag.payload()));
    }

    /** SHA-256 of the serialized request body: it attests to what the client serialized, not to what the broker received. */
    static String digest(AbstractRequest request) {
        try {
            var body = request.serialize();
            var bytes = new byte[body.remaining()];
            body.duplicate().get(bytes);
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }
}
