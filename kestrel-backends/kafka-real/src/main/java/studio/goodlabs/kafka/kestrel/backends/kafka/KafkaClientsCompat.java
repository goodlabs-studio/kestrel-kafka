// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.kafka;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.ApiVersionsResponseData;
import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.Readable;
import org.apache.kafka.common.requests.AbstractRequest;
import org.apache.kafka.common.requests.ApiVersionsResponse;
import org.apache.kafka.common.requests.RequestAndSize;

/**
 * The few places where the backend calls kafka-clients methods whose binary shape differs between the 3.x and 4.x client lines,
 * done so that one build links against both and runs with whichever kafka-clients a consumer resolves.
 *
 * <p>Every call here is the same kafka-clients call the backend made before 4.x support: it is only looked up by the signature the
 * kafka-clients on the classpath has. On 3.x that is the 3.x method itself, so behaviour there is unchanged; on 4.x it is the
 * renamed or moved equivalent. Two things differ between the lines:
 * <ul>
 *   <li>{@code AbstractRequest.parseRequest} and {@code ApiVersionsResponse.parse} take a {@code ByteBuffer} on 3.x and a
 *       {@code Readable} on 4.1 and later;</li>
 *   <li>the record classes ({@code MemoryRecords}, {@code RecordBatch}) moved to {@code org.apache.kafka.common.record.internal}
 *       in 4.3, so {@code PartitionProduceData.records()} returns a different type;</li>
 * </ul>
 * and Produce version 13 (4.1 and later, KIP-516) carries a topic id, which 3.x has no method for. Nothing else in the backend may
 * name {@code org.apache.kafka.common.record} or call these methods directly.
 */
final class KafkaClientsCompat {

    /** {@code RecordBatch.NO_PRODUCER_ID}: a batch without an idempotent or transactional producer. */
    static final long NO_PRODUCER_ID = -1L;
    /** {@code RecordBatch.NO_PRODUCER_EPOCH}. */
    static final short NO_PRODUCER_EPOCH = -1;

    /** The producer identity a record batch header carries, as {@code RecordBatch} reads it. */
    record BatchHeader(long producerId, short producerEpoch, int baseSequence) {}

    private static final Method PARSE_REQUEST = firstOf(AbstractRequest.class, "parseRequest",
            new Class<?>[] {ApiKeys.class, short.class, ByteBuffer.class},
            new Class<?>[] {ApiKeys.class, short.class, Readable.class});
    private static final Method PARSE_API_VERSIONS = firstOf(ApiVersionsResponse.class, "parse",
            new Class<?>[] {ByteBuffer.class, short.class},
            new Class<?>[] {Readable.class, short.class});

    private static final Class<?> MEMORY_RECORDS = recordClass("MemoryRecords");
    private static final Class<?> RECORD_BATCH = recordClass("RecordBatch");
    private static final Method BATCHES = required(MEMORY_RECORDS, "batches");
    private static final Method PRODUCER_ID = required(RECORD_BATCH, "producerId");
    private static final Method PRODUCER_EPOCH = required(RECORD_BATCH, "producerEpoch");
    private static final Method BASE_SEQUENCE = required(RECORD_BATCH, "baseSequence");

    private static final Optional<Method> RECORDS = optional(ProduceRequestData.PartitionProduceData.class, "records");
    private static final Optional<Method> TOPIC_ID = optional(ProduceRequestData.TopicProduceData.class, "topicId");

    /** {@code AbstractRequest.parseRequest(api, version, body).request}. */
    static AbstractRequest parseRequest(ApiKeys api, short version, ByteBuffer body) {
        Object argument = PARSE_REQUEST.getParameterTypes()[2] == ByteBuffer.class ? body : new ByteBufferAccessor(body);
        return ((RequestAndSize) invoke(PARSE_REQUEST, null, api, version, argument)).request;
    }

    /** {@code ApiVersionsResponse.parse(buffer, version).data()}. */
    static ApiVersionsResponseData parseApiVersionsResponse(ByteBuffer buffer, short version) {
        Object argument = PARSE_API_VERSIONS.getParameterTypes()[0] == ByteBuffer.class ? buffer : new ByteBufferAccessor(buffer);
        return ((ApiVersionsResponse) invoke(PARSE_API_VERSIONS, null, argument, version)).data();
    }

    /** The topic id a Produce topic carries (version 13 and later), when it carries one that is not zero; never on 3.x. */
    static Optional<String> topicId(ProduceRequestData.TopicProduceData topic) {
        return TOPIC_ID.map(m -> invoke(m, topic))
                .filter(Uuid.class::isInstance)
                .map(Uuid.class::cast)
                .filter(id -> !Uuid.ZERO_UUID.equals(id))
                .map(Uuid::toString);
    }

    /**
     * The headers of the record batches a Produce partition carries, in order, as {@code MemoryRecords.batches()} reads them; empty
     * when its records are not {@code MemoryRecords}. A batch Kafka cannot read throws what Kafka throws.
     */
    static List<BatchHeader> batches(ProduceRequestData.PartitionProduceData partition) {
        Object records = RECORDS.map(m -> invoke(m, partition)).orElse(null);
        if (!MEMORY_RECORDS.isInstance(records)) {
            return List.of();
        }
        List<BatchHeader> headers = new ArrayList<>();
        for (Object batch : (Iterable<?>) invoke(BATCHES, records)) {
            headers.add(new BatchHeader(
                    (Long) invoke(PRODUCER_ID, batch),
                    (Short) invoke(PRODUCER_EPOCH, batch),
                    (Integer) invoke(BASE_SEQUENCE, batch)));
        }
        return List.copyOf(headers);
    }

    /** {@code org.apache.kafka.common.record.<name>} up to 4.2, {@code org.apache.kafka.common.record.internal.<name>} from 4.3. */
    private static Class<?> recordClass(String name) {
        ClassLoader loader = ProduceRequestData.class.getClassLoader();
        for (String pkg : List.of("org.apache.kafka.common.record.", "org.apache.kafka.common.record.internal.")) {
            try {
                return Class.forName(pkg + name, false, loader);
            } catch (ClassNotFoundException absent) {
                // The other client line.
            }
        }
        throw new IllegalStateException("kafka-clients has no " + name + " in either record package");
    }

    private static Method firstOf(Class<?> type, String name, Class<?>[]... signatures) {
        for (Class<?>[] signature : signatures) {
            try {
                return type.getMethod(name, signature);
            } catch (NoSuchMethodException absent) {
                // The other client line.
            }
        }
        throw new IllegalStateException("kafka-clients has no " + type.getName() + "." + name + " of a known signature");
    }

    private static Method required(Class<?> type, String name) {
        return optional(type, name)
                .orElseThrow(() -> new IllegalStateException("kafka-clients has no " + type.getName() + "." + name + "()"));
    }

    private static Optional<Method> optional(Class<?> type, String name) {
        try {
            return Optional.of(type.getMethod(name));
        } catch (NoSuchMethodException absent) {
            return Optional.empty();
        }
    }

    private static Object invoke(Method method, Object target, Object... arguments) {
        try {
            return method.invoke(target, arguments);
        } catch (IllegalAccessException e) {
            throw new IllegalStateException("kafka-clients " + method + " is not accessible", e);
        } catch (InvocationTargetException e) {
            // What kafka-clients threw, as the direct call would have thrown it.
            if (e.getCause() instanceof RuntimeException runtime) {
                throw runtime;
            }
            if (e.getCause() instanceof Error error) {
                throw error;
            }
            throw new IllegalStateException(e.getCause());
        }
    }

    private KafkaClientsCompat() {}
}
