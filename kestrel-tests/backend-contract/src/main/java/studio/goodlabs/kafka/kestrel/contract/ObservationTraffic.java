package studio.goodlabs.kafka.kestrel.contract;

import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.domain.event.ResponseErrors;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;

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
     * The sequence of the last event the backend has recorded for {@code session} (0 if none).
     * It is read after a stimulus has returned, so every event that stimulus caused is recorded
     * and its sequence is at most this: the contracts use it as the completion boundary of a
     * stimulus, and wait for subscribers to reach it, instead of guessing from silence. How a
     * backend's test class learns it is the backend's business (a control-plane query, a
     * backend-local accessor).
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
}
