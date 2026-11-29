// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.domain.event.CoordinatorKeys;
import studio.goodlabs.kafka.kestrel.domain.event.PartitionReference;
import studio.goodlabs.kafka.kestrel.domain.event.ProduceCompression;
import studio.goodlabs.kafka.kestrel.domain.event.RequestDetails;
import studio.goodlabs.kafka.kestrel.domain.event.RequestGroups;
import studio.goodlabs.kafka.kestrel.domain.event.RequestTopics;
import studio.goodlabs.kafka.kestrel.domain.event.ResponseErrors;
import studio.goodlabs.kafka.kestrel.domain.event.TopicReference;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;

/**
 * How a backend's test class makes the backend handle real requests and connections, which the
 * observation contracts need and the contract suite cannot do itself (it knows no Kafka client).
 * Observation is independent of fault injection (ADR-0006), so ordinary traffic is what the general
 * contracts use; a backend that supports faults also supports the rule-specific methods.
 *
 * <p>A backend that advertises an event type that arises from traffic must supply a driver
 * able to cause it, otherwise its contract fails: nothing else can show that it records the event.
 */
public interface ObservationTraffic {

    /**
     * The sequence of the last event recorded for {@code session} once every <b>response write</b> that reached a client has been
     * recorded (0 if none): the settled response watermark. Three boundaries are different things and this is only the second:
     *
     * <ul>
     *   <li>the recorder's watermark, the evidence recorded so far, which can be short by the events that conclude a stimulus;
     *   <li>this, the settled response watermark: a response is visible to its client before its {@code ResponseWritten} is
     *       recorded (ADR-0006), so an implementation does not answer while a response that was written is still being recorded;
     *   <li>stimulus completion, that all the evidence of an identified operation is recorded.
     * </ul>
     *
     * <p>This does not establish the third. What a client call causes without a response being written (a connection the
     * backend closes or resets, a response that is withheld, dropped or retained, a request that is never acknowledged) is not
     * accounted for by response writes and can be recorded after this returns. A contract that asserts something about such an
     * operation waits for that operation's own terminal event ({@link ObservationProbe#awaitMatching}), and one that counts
     * events waits for the event it counts, never for this alone. It must never be approximated with a sleep, a repeated query, a
     * count that stopped changing or a quiet period. How a backend's test class learns it is the backend's business (a
     * control-plane query, a backend-local accessor).
     */
    long lastRecordedSequence(ClusterSession session);

    /**
     * Sends one ordinary Produce request to {@code contract-topic}, partition 0, and returns once
     * the backend has finished handling it (the response was written, or the connection closed).
     * Rules armed in the session that select it apply to it.
     */
    void sendRequest(ClusterSession session);

    /**
     * Sends the request that the already armed {@code rule} selects. By default that is the same
     * Produce as {@link #sendRequest}, which every rule of the contract suite selects.
     */
    default void sendMatchingRequest(ClusterSession session, FaultRule rule) {
        sendRequest(session);
    }

    /**
     * The result of one ordinary Produce, as the client saw it. {@link #sendRequest} returns when
     * the backend is done; this also reports what the client was told, which is what a fault
     * capability promises. A backend that advertises a fault capability must supply it.
     */
    default ProduceResult produce(ClusterSession session) {
        throw new UnsupportedOperationException("this traffic driver cannot report what a client was told");
    }

    /**
     * What a Produce looked like from the client. Exactly one of the three holds: it was
     * acknowledged, it failed with a Kafka error code, or its connection was lost.
     */
    record ProduceResult(boolean acknowledged, java.util.OptionalInt errorCode, boolean connectionLost) {
        public static ProduceResult ok() {
            return new ProduceResult(true, java.util.OptionalInt.empty(), false);
        }

        public static ProduceResult error(int code) {
            return new ProduceResult(false, java.util.OptionalInt.of(code), false);
        }

        public static ProduceResult disconnected() {
            return new ProduceResult(false, java.util.OptionalInt.empty(), true);
        }
    }

    /**
     * The error code of {@code contract-topic}-0 in the response to <em>one Produce request written by hand on the wire</em>,
     * by something that is not a Kafka client (a raw connection that encodes the request and decodes the response itself), so
     * what the backend answered is read exactly as encoded. A Kafka client interprets some codes (a duplicate sequence number
     * is an acknowledged duplicate to it, so it reports no error), which is why a code a client absorbs can be proven only
     * this way. A backend that advertises such a code must supply it.
     */
    default java.util.OptionalInt nativeProduceErrorCode(ClusterSession session) {
        throw new UnsupportedOperationException("this traffic driver cannot send a native Produce");
    }

    /**
     * How many records the log of {@code contract-topic}, partition 0, holds, read through a Kafka
     * client. This is the only way to show that a request was <em>applied</em>, which is what an
     * after-apply fault promises, so a backend that advertises one must supply it.
     */
    default long recordsInLog(ClusterSession session) {
        throw new UnsupportedOperationException("this traffic driver cannot read the log");
    }

    /**
     * One Produce to {@code contract-topic}, partition 0, whose value is {@code payloadBytes} bytes of data a compressor cannot
     * shrink, and what the client was told. Needed only by a backend that advertises {@code cluster.topic.config.max-message-bytes}.
     */
    default ProduceResult produceWithPayload(ClusterSession session, int payloadBytes) {
        throw new UnsupportedOperationException("this traffic driver cannot produce a payload of a given size");
    }

    /**
     * Sends {@code count} Produce requests of one record each to {@code contract-topic}, partition
     * 0, from <em>one idempotent producer</em> (one producer id and epoch, base sequences 0 to
     * count-1), and returns once the backend has handled the last. Needed only by a backend that
     * advertises {@code observation.field.request-observed.producer-identity}.
     */
    default void sendIdempotentProduces(ClusterSession session, int count) {
        throw new UnsupportedOperationException("this traffic driver cannot send idempotent produces");
    }

    /**
     * Makes one consumer fetch from {@code contract-topic}, partition 0, until the backend has
     * handled at least {@code count} Fetch requests of that consumer, and returns. Needed only by a
     * backend that advertises {@code observation.field.request-observed.fetch-session}.
     */
    default void sendFetches(ClusterSession session, int count) {
        throw new UnsupportedOperationException("this traffic driver cannot send fetches");
    }

    /**
     * Sends one ordinary Produce like {@link #sendRequest} whose value is {@code payloadBytes} bytes
     * long, so two calls differ only in the size of what they carry, and returns once the backend has
     * handled it. Needed only by a backend that advertises
     * {@code observation.field.request-observed.bytes} or {@code observation.field.response-written.bytes}.
     */
    default void sendRequestWithPayload(ClusterSession session, int payloadBytes) {
        throw new UnsupportedOperationException("this traffic driver cannot send a payload of a given size");
    }

    /**
     * Sends one ordinary Produce like {@link #sendRequest} with the given {@code acks} (-1, 0 or 1) and returns once the
     * backend has handled it (for {@code acks=0} the request was received and recorded, no response is awaited). The mode is
     * set by the client, so it is independent of what the backend reports. Needed only by a backend that advertises
     * {@code observation.field.request-observed.produce-acks}, and by the absence check of one that does not.
     */
    default void sendProduceWithAcks(ClusterSession session, short acks) {
        throw new UnsupportedOperationException("this traffic driver cannot send a Produce with a given acks");
    }

    /**
     * Runs one member of {@code group} on the KIP-848 consumer protocol ({@code group.protocol=consumer}:
     * a consumer that subscribes to {@code contract-topic}, heartbeats until it is assigned the
     * partition, and stops) and returns once the backend has handled it. Needed only by a backend that
     * advertises {@code observation.field.request-observed.group-member}; a backend that cannot
     * process the consumer protocol must not advertise the member epoch, and so must not implement it.
     */
    default void runConsumerProtocolMember(ClusterSession session, String group) {
        throw new UnsupportedOperationException("this traffic driver cannot run a member of the consumer protocol");
    }

    /**
     * Makes one consumer ask for {@code contract-topic}, partition 0, at an offset far beyond the end
     * of its log, so that the backend answers the Fetch with {@code OFFSET_OUT_OF_RANGE} for that
     * partition (and {@code NONE} at the top level), and returns once the backend has answered. Needed
     * only by a backend that advertises {@code observation.field.response-written.errors}.
     */
    default void fetchBeyondTheEndOfTheLog(ClusterSession session) {
        throw new UnsupportedOperationException("this traffic driver cannot fetch beyond the end of the log");
    }

    /**
     * The requests a test writes by hand, byte for byte, because an unmodified client library either hides the code the answer
     * carries (it retries, interprets or closes) or cannot be made to send the request at all. Each is answered by the
     * backend with the errors its {@link #askByHand} witness reads off the wire.
     */
    enum HandRequest {
        /** A SaslHandshake (api 17, version 1) for a mechanism no broker offers: answered UNSUPPORTED_SASL_MECHANISM (33). */
        SASL_HANDSHAKE_UNSUPPORTED_MECHANISM(17, false),
        /** A SaslHandshake (api 17, version 1) for PLAIN, a mechanism the cluster accepts: answered without an error. */
        SASL_HANDSHAKE_SUPPORTED_MECHANISM(17, false),
        /** A PushTelemetry (api 72, version 0) under a subscription the cluster never assigned: UNKNOWN_SUBSCRIPTION_ID (117). */
        PUSH_TELEMETRY_UNKNOWN_SUBSCRIPTION(72, true),
        /** A DescribeConfigs (api 32, version 4) for the topic {@code contract-topic} and a topic that does not exist, in that order. */
        DESCRIBE_CONFIGS_PRESENT_AND_MISSING_TOPIC(32, false),
        /** An OffsetForLeaderEpoch (api 23, version 4) for partition 0 of {@code contract-topic} and of a topic that does not exist, in that order. */
        OFFSET_FOR_LEADER_EPOCH_PRESENT_AND_MISSING_TOPIC(23, false);

        private final int api;
        private final boolean needsKafka40;

        HandRequest(int api, boolean needsKafka40) {
            this.api = api;
            this.needsKafka40 = needsKafka40;
        }

        /** The Kafka API key of the request. */
        public int api() {
            return api;
        }

        /** Whether the cluster must present Kafka 4.0 or later for the API to be served (PushTelemetry, KIP-714). */
        public boolean needsKafka40() {
            return needsKafka40;
        }
    }

    /**
     * Writes {@code request} by hand on a connection of its own and returns the errors its answer carried, as an independent
     * reader of the frame (not the backend's own decoding) reports them: the top-level code where the API has one, and one entry
     * per resource or partition in the order the answer lists them (resources as {@link ResponseErrors.Entity.ConfigResource},
     * partitions as {@link ResponseErrors.Entity.Partition}). Returns once the answer was read; the backend may still be
     * recording it. Needed only by a backend that advertises {@code observation.field.response-written.errors}.
     */
    default ResponseErrors askByHand(ClusterSession session, HandRequest request) {
        throw new UnsupportedOperationException("this traffic driver cannot write " + request + " by hand");
    }

    /**
     * Runs one static member of {@code group} with {@code instanceId} (a consumer that subscribes to
     * {@code contract-topic}, joins, is assigned the partition, commits an offset and stops without
     * leaving) and returns once the backend has handled it. Needed only by a backend that advertises
     * {@code observation.field.request-observed.group-member}.
     */
    default void runStaticGroupMember(ClusterSession session, String group, String instanceId) {
        throw new UnsupportedOperationException("this traffic driver cannot run a group member");
    }

    /**
     * Runs one new Kafka client, with connections of its own that no other client shares: it sends
     * {@code produces} ordinary Produce requests (as {@link #sendRequest}) and then closes itself, so
     * the backend sees its connections close. Returns once the backend has handled the last Produce;
     * the closes may trail it. Needed only by a backend that advertises one of the
     * {@code observation.field.*.connection} capabilities, and by one whose test class implements the
     * contract that proves their absence.
     */
    default void sendProducesFromClient(ClusterSession session, int produces) {
        throw new UnsupportedOperationException("this traffic driver cannot run a client of its own");
    }

    /**
     * Opens a connection and closes it from the client side, without a fault, and returns once
     * the backend has noticed. Needed only by a backend that advertises
     * {@code observation.event.connection-closed}.
     */
    default void closeConnection(ClusterSession session) {
        throw new UnsupportedOperationException("this traffic driver cannot close a client connection");
    }

    /** How many entries the "many" detail requests name: several times {@link RequestDetails#MAX_LIST_ENTRIES}. */
    int MANY_ENTRIES = 5_000;

    /** {@code contract-topic}, partition 0: the partition a hand-written Produce is addressed to. */
    PartitionReference DETAIL_PARTITION = new PartitionReference(new TopicReference.Resolved("contract-topic"), 0);

    /**
     * The requests a test writes by hand for the details of a request (ADR-0006, amendment of #56). Each names the API and the
     * version it is written at and {@link #carries()}: the details that request's bytes hold, which is what a backend that
     * advertises the matching capability must report, and nothing else. The bytes are written independently of the backend (the
     * Apache Kafka client's own message classes, on a connection of the test's own), so what the request carried is known
     * without asking the backend. A request that addresses a partition addresses {@code contract-topic}, partition 0.
     */
    enum DetailRequest {
        /** A FindCoordinator v0 for the group {@code detail-group-a}: v0 has no key type. */
        FIND_COORDINATOR_V0_GROUP(10, 0, RequestDetails.ofCoordinatorKeys(
                new CoordinatorKeys(OptionalInt.empty(), List.of("detail-group-a"), false))),
        /** A FindCoordinator v1 for the group {@code detail-group-a}: key type 0. */
        FIND_COORDINATOR_V1_GROUP(10, 1, RequestDetails.ofCoordinatorKeys(
                new CoordinatorKeys(OptionalInt.of(CoordinatorKeys.GROUP), List.of("detail-group-a"), false))),
        /** A FindCoordinator v3 for the transactional id {@code detail-txn-a}: key type 1. */
        FIND_COORDINATOR_V3_TRANSACTION(10, 3, RequestDetails.ofCoordinatorKeys(
                new CoordinatorKeys(OptionalInt.of(CoordinatorKeys.TRANSACTION), List.of("detail-txn-a"), false))),
        /** A FindCoordinator v4 for the groups {@code detail-group-b} then {@code detail-group-a}, in that order. */
        FIND_COORDINATOR_V4_TWO_GROUPS(10, 4, RequestDetails.ofCoordinatorKeys(
                new CoordinatorKeys(OptionalInt.of(CoordinatorKeys.GROUP), List.of("detail-group-b", "detail-group-a"), false))),
        /** A FindCoordinator v4 for the transactional ids {@code detail-txn-a} then {@code detail-txn-b}. */
        FIND_COORDINATOR_V4_TWO_TRANSACTIONS(10, 4, RequestDetails.ofCoordinatorKeys(new CoordinatorKeys(
                OptionalInt.of(CoordinatorKeys.TRANSACTION), List.of("detail-txn-a", "detail-txn-b"), false))),

        /** A Produce v9 with acks 0 and one uncompressed batch. */
        PRODUCE_ACKS_NONE(0, 9, produce(ProduceCompression.NONE)),
        /** A Produce v9 with acks 1 and one uncompressed batch. */
        PRODUCE_ACKS_LEADER(0, 9, produce(ProduceCompression.NONE)),
        /** A Produce v9 with acks -1 (all) and one uncompressed batch. */
        PRODUCE_ACKS_ALL(0, 9, produce(ProduceCompression.NONE)),
        /** A Produce v9 with acks 1 and one gzip batch. */
        PRODUCE_GZIP(0, 9, produce(ProduceCompression.GZIP)),
        /** A Produce v9 with acks 1 and two batches for the partition, the first gzip and the second uncompressed. */
        PRODUCE_GZIP_THEN_NONE(0, 9, new RequestDetails(
                Optional.empty(), Optional.empty(), Optional.empty(),
                Optional.of(new ProduceCompression(List.of(
                        new ProduceCompression.BatchCodec(DETAIL_PARTITION, ProduceCompression.GZIP),
                        new ProduceCompression.BatchCodec(DETAIL_PARTITION, ProduceCompression.NONE)), false)),
                Optional.empty())),

        /** An EndTxn v3 that commits the transaction of {@code detail-txn}. */
        END_TXN_COMMIT(26, 3, RequestDetails.ofEndTxn(true)),
        /** An EndTxn v3 that aborts the transaction of {@code detail-txn}. */
        END_TXN_ABORT(26, 3, RequestDetails.ofEndTxn(false)),

        /** A Metadata v9 for the topics {@code contract-topic} and {@code detail-missing}, by name, in that order. */
        METADATA_TWO_TOPICS(3, 9, RequestDetails.ofTopics(new RequestTopics(false,
                List.of(RequestTopics.Target.of("contract-topic"), RequestTopics.Target.of("detail-missing")), false))),
        /** A Metadata v9 for every topic (a null topic list). */
        METADATA_ALL_TOPICS(3, 9, RequestDetails.ofTopics(new RequestTopics(true, List.of(), false))),
        /** A Metadata v9 for no topic (an empty topic list). */
        METADATA_NO_TOPICS(3, 9, RequestDetails.ofTopics(new RequestTopics(false, List.of(), false))),
        /** A Metadata v0 with an empty topic list, which in version 0 asks for every topic. */
        METADATA_V0_EMPTY_LIST(3, 0, RequestDetails.ofTopics(new RequestTopics(true, List.of(), false))),

        /** A ListOffsets v5 for partitions 0 and 1 of {@code contract-topic} and partition 0 of {@code detail-missing}. */
        LIST_OFFSETS_THREE_PARTITIONS(2, 5, RequestDetails.ofTopics(new RequestTopics(false, List.of(
                RequestTopics.Target.of("contract-topic", 0),
                RequestTopics.Target.of("contract-topic", 1),
                RequestTopics.Target.of("detail-missing", 0)), false))),

        /** An OffsetFetch v7 for the group {@code detail-group-a}, which has one group field. */
        OFFSET_FETCH_V7_GROUP(9, 7, RequestDetails.ofGroups(new RequestGroups(List.of("detail-group-a"), false))),
        /** An OffsetFetch v8 for the groups {@code detail-group-b} then {@code detail-group-a}, in that order. */
        OFFSET_FETCH_V8_TWO_GROUPS(9, 8, RequestDetails.ofGroups(
                new RequestGroups(List.of("detail-group-b", "detail-group-a"), false))),

        /** A Metadata v9 for {@link ObservationTraffic#MANY_ENTRIES} topics {@code many-topic-0} to {@code many-topic-N}, far past what an event retains. */
        METADATA_MANY_TOPICS(3, 9, RequestDetails.ofTopics(new RequestTopics(false,
                java.util.stream.IntStream.range(0, MANY_ENTRIES).mapToObj(i -> RequestTopics.Target.of("many-topic-" + i)).toList(), false))),
        /** A FindCoordinator v4 for {@link ObservationTraffic#MANY_ENTRIES} groups {@code many-group-0} to {@code many-group-N}, far past what an event retains. */
        FIND_COORDINATOR_V4_MANY_GROUPS(10, 4, RequestDetails.ofCoordinatorKeys(new CoordinatorKeys(
                OptionalInt.of(CoordinatorKeys.GROUP),
                java.util.stream.IntStream.range(0, MANY_ENTRIES).mapToObj(i -> "many-group-" + i).toList(), false))),

        /** A LeaveGroup v2 for the group {@code detail-group-a} and one member. */
        LEAVE_GROUP_V2(13, 2, RequestDetails.ofGroups(new RequestGroups(List.of("detail-group-a"), false))),
        /** A LeaveGroup v3 for the group {@code detail-group-a} and two members (the members are not reported). */
        LEAVE_GROUP_V3(13, 3, RequestDetails.ofGroups(new RequestGroups(List.of("detail-group-a"), false)));

        private final int api;
        private final int version;
        private final RequestDetails carries;

        DetailRequest(int api, int version, RequestDetails carries) {
            this.api = api;
            this.version = version;
            this.carries = carries;
        }

        private static RequestDetails produce(int codec) {
            return RequestDetails.ofProduce(Optional.of(new ProduceCompression(
                    List.of(new ProduceCompression.BatchCodec(DETAIL_PARTITION, codec)), false)));
        }

        /** The Kafka API key of the request. */
        public int api() {
            return api;
        }

        /** The version the request is written at. */
        public int version() {
            return version;
        }

        /** The details the bytes of this request hold: what a backend advertising the matching capabilities must report. */
        public RequestDetails carries() {
            return carries;
        }
    }

    /**
     * Writes {@code request} by hand on a connection of its own and returns once the backend has handled it (an answer was read,
     * or for a Produce with acks 0, which has none, a later request of the same connection was). The backend may still be
     * recording it, so a caller waits for {@link #lastRecordedSequence}. The request may be answered with an error (a commit of a
     * transaction nobody opened): what it carried is what is observed, and nothing here depends on the answer. Needed only by a
     * backend that advertises one of the {@code observation.field.request-observed} detail capabilities.
     */
    default void sendByHand(ClusterSession session, DetailRequest request) {
        throw new UnsupportedOperationException("this traffic driver cannot write " + request + " by hand");
    }
}
