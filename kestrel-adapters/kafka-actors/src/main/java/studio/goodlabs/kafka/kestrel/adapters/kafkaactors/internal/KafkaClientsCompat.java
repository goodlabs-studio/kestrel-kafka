// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import java.lang.reflect.Array;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.message.EndTxnRequestData;
import org.apache.kafka.common.message.OffsetCommitRequestData;
import org.apache.kafka.common.message.OffsetFetchRequestData;
import org.apache.kafka.common.message.OffsetFetchResponseData;
import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.message.TxnOffsetCommitRequestData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.Readable;
import org.apache.kafka.common.requests.AbstractRequest;
import org.apache.kafka.common.requests.AbstractResponse;
import org.apache.kafka.common.requests.EndTxnRequest;
import org.apache.kafka.common.requests.OffsetCommitRequest;
import org.apache.kafka.common.requests.OffsetFetchRequest;
import org.apache.kafka.common.requests.OffsetFetchResponse;
import org.apache.kafka.common.requests.ProduceRequest;
import org.apache.kafka.common.requests.TxnOffsetCommitRequest;

/**
 * The kafka-clients calls of the wire actors whose binary shape differs between the 3.x and 4.x client lines, made so that one
 * build links against both and runs with whichever kafka-clients a consumer resolves.
 *
 * <p>Every call is the kafka-clients call the actors made before 4.x support, looked up by the signature the line on the classpath
 * has. On 3.x that is the 3.x method itself, so behaviour there is unchanged. On 4.x it is the replacement:
 * <ul>
 *   <li>{@code ProduceRequest.forMagic} became {@code ProduceRequest.builder} (4.0; only the v2 log format remains);</li>
 *   <li>{@code EndTxnRequest.Builder(data)} gained an {@code isTransactionV2Enabled} flag (4.0), passed as {@code false}: the
 *       actors drive the classic transaction protocol;</li>
 *   <li>{@code TxnOffsetCommitRequest.Builder(data)} became {@code forTopicNames(data, isTransactionV2Enabled)} (4.4), passed
 *       {@code false};</li>
 *   <li>the {@code OffsetCommitRequest.Builder} and {@code OffsetFetchRequest.Builder} constructors became {@code forTopicNames}
 *       factories (4.1), which take the request data the 3.x constructors built;</li>
 *   <li>{@code OffsetFetchResponse.error()}, {@code groupLevelError} and {@code partitionDataMap} became {@code group(groupId)}
 *       (4.1), which answers the same errors and offsets as one response group;</li>
 *   <li>{@code AbstractResponse.parseResponse(ApiKeys, …, short)} takes a {@code Readable} (4.1);</li>
 *   <li>the record classes moved to {@code org.apache.kafka.common.record.internal} (4.3) and {@code AppInfoParser} to
 *       {@code org.apache.kafka.common.utils.internals} (4.4).</li>
 * </ul>
 * Nothing else in the actors may name those classes or call those methods directly.
 */
public final class KafkaClientsCompat {

    /** {@code RecordBatch.CURRENT_MAGIC_VALUE}: the v2 log format, the only one 4.x writes. */
    static final byte CURRENT_MAGIC_VALUE = 2;
    /** {@code RecordBatch.NO_PARTITION_LEADER_EPOCH}. */
    static final int NO_PARTITION_LEADER_EPOCH = -1;

    private static final ClassLoader LOADER = ProduceRequestData.class.getClassLoader();

    private static final Method PARSE_RESPONSE = firstOf(AbstractResponse.class, "parseResponse",
            new Class<?>[] {ApiKeys.class, ByteBuffer.class, short.class},
            new Class<?>[] {ApiKeys.class, Readable.class, short.class});

    private static final Optional<Method> FOR_MAGIC = optional(ProduceRequest.class, "forMagic", byte.class, ProduceRequestData.class);
    private static final Optional<Method> REQUIRED_MAGIC = optional(ProduceRequest.class, "requiredMagicForVersion", short.class);
    private static final Optional<Method> PRODUCE_BUILDER = optional(ProduceRequest.class, "builder", ProduceRequestData.class);

    private static final Class<?> MEMORY_RECORDS = recordClass("MemoryRecords");
    private static final Class<?> SIMPLE_RECORD = recordClass("SimpleRecord");
    private static final Class<?> BASE_RECORDS = recordClass("BaseRecords");
    private static final Class<?> SIMPLE_RECORDS = SIMPLE_RECORD.arrayType();
    private static final Method WITH_RECORDS = required(MEMORY_RECORDS, "withRecords", byte.class, Compression.class, SIMPLE_RECORDS);
    private static final Method WITH_TRANSACTIONAL_RECORDS = required(MEMORY_RECORDS, "withTransactionalRecords", byte.class,
            long.class, Compression.class, long.class, short.class, int.class, int.class, SIMPLE_RECORDS);
    private static final Method SET_RECORDS = required(ProduceRequestData.PartitionProduceData.class, "setRecords", BASE_RECORDS);

    private KafkaClientsCompat() {}

    /** The kafka-clients release on the classpath: {@code AppInfoParser.getVersion()}. */
    public static String clientsVersion() {
        for (String name : List.of("org.apache.kafka.common.utils.AppInfoParser", "org.apache.kafka.common.utils.internals.AppInfoParser")) {
            try {
                return (String) invoke(Class.forName(name, true, LOADER).getMethod("getVersion"), null);
            } catch (ClassNotFoundException | NoSuchMethodException absent) {
                // The other client line.
            }
        }
        throw new IllegalStateException("kafka-clients has no AppInfoParser.getVersion() in either package");
    }

    /** {@code AbstractResponse.parseResponse(api, buffer, version)}. */
    static AbstractResponse parseResponse(ApiKeys api, ByteBuffer buffer, short version) {
        Object argument = PARSE_RESPONSE.getParameterTypes()[1] == ByteBuffer.class ? buffer : new ByteBufferAccessor(buffer);
        return (AbstractResponse) invoke(PARSE_RESPONSE, null, api, argument, version);
    }

    /** {@code request.serialize()}: the body as a {@code ByteBuffer} on 3.x; on 4.1+, where it is a {@code ByteBufferAccessor}, its buffer. */
    static ByteBuffer serializedBody(AbstractRequest request) {
        Object body = invoke(required(AbstractRequest.class, "serialize"), request);
        return body instanceof ByteBuffer buffer ? buffer : ((ByteBufferAccessor) body).buffer();
    }

    /** {@code ProduceRequest.forMagic(ProduceRequest.requiredMagicForVersion(version), data)}; on 4.x {@code builder(data)}. */
    static AbstractRequest.Builder<?> produceForVersion(short version, ProduceRequestData data) {
        if (FOR_MAGIC.isPresent() && REQUIRED_MAGIC.isPresent()) {
            return (AbstractRequest.Builder<?>) invoke(FOR_MAGIC.get(), null, invoke(REQUIRED_MAGIC.get(), null, version), data);
        }
        return produceBuilder(data);
    }

    /** {@code ProduceRequest.forMagic(magic, data)}; on 4.x, where v2 is the only format, {@code builder(data)}. */
    static AbstractRequest.Builder<?> produceForMagic(byte magic, ProduceRequestData data) {
        if (FOR_MAGIC.isPresent()) {
            return (AbstractRequest.Builder<?>) invoke(FOR_MAGIC.get(), null, magic, data);
        }
        if (magic != CURRENT_MAGIC_VALUE) {
            throw new IllegalArgumentException("kafka-clients " + clientsVersion() + " writes only the v2 log format, not magic " + magic);
        }
        return produceBuilder(data);
    }

    private static AbstractRequest.Builder<?> produceBuilder(ProduceRequestData data) {
        Method builder = PRODUCE_BUILDER.orElseThrow(() -> new IllegalStateException("kafka-clients has neither ProduceRequest.forMagic nor builder"));
        return (AbstractRequest.Builder<?>) invoke(builder, null, data);
    }

    /** {@code new EndTxnRequest.Builder(data)}; on 4.x {@code new EndTxnRequest.Builder(data, false)}, the classic protocol. */
    static AbstractRequest.Builder<?> endTxn(EndTxnRequestData data) {
        try {
            return EndTxnRequest.Builder.class.getConstructor(EndTxnRequestData.class).newInstance(data);
        } catch (NoSuchMethodException fourX) {
            return construct(EndTxnRequest.Builder.class, new Class<?>[] {EndTxnRequestData.class, boolean.class}, data, false);
        } catch (ReflectiveOperationException e) {
            throw rethrow(e);
        }
    }

    /**
     * {@code new TxnOffsetCommitRequest.Builder(data)}; on 4.4 and later {@code TxnOffsetCommitRequest.Builder.forTopicNames(data,
     * false)}, the classic protocol.
     */
    static AbstractRequest.Builder<?> txnOffsetCommit(TxnOffsetCommitRequestData data) {
        try {
            return TxnOffsetCommitRequest.Builder.class.getConstructor(TxnOffsetCommitRequestData.class).newInstance(data);
        } catch (NoSuchMethodException fourFour) {
            return (AbstractRequest.Builder<?>) invoke(required(TxnOffsetCommitRequest.Builder.class, "forTopicNames",
                    TxnOffsetCommitRequestData.class, boolean.class), null, data, false);
        } catch (ReflectiveOperationException e) {
            throw rethrow(e);
        }
    }

    /** {@code new OffsetCommitRequest.Builder(data)}; on 4.1 and later {@code OffsetCommitRequest.Builder.forTopicNames(data)}. */
    static AbstractRequest.Builder<?> offsetCommit(OffsetCommitRequestData data) {
        try {
            return OffsetCommitRequest.Builder.class.getConstructor(OffsetCommitRequestData.class).newInstance(data);
        } catch (NoSuchMethodException fourOne) {
            return (AbstractRequest.Builder<?>) invoke(required(OffsetCommitRequest.Builder.class, "forTopicNames",
                    OffsetCommitRequestData.class), null, data);
        } catch (ReflectiveOperationException e) {
            throw rethrow(e);
        }
    }

    /** {@code new OffsetFetchRequest.Builder(groupId, requireStable, partitions, throwOnFetchStableOffsetsUnsupported)}. */
    static AbstractRequest.Builder<?> offsetFetch(String groupId, boolean requireStable, List<TopicPartition> partitions,
            boolean throwOnFetchStableOffsetsUnsupported) {
        try {
            return OffsetFetchRequest.Builder.class.getConstructor(String.class, boolean.class, List.class, boolean.class)
                    .newInstance(groupId, requireStable, partitions, throwOnFetchStableOffsetsUnsupported);
        } catch (NoSuchMethodException fourOne) {
            // The data the 3.x constructor built: one group, its member unset (null, -1), its partitions by topic.
            var group = new OffsetFetchRequestData.OffsetFetchRequestGroup().setGroupId(groupId).setMemberId(null).setMemberEpoch(-1)
                    .setTopics(topics(partitions));
            return offsetFetchForTopicNames(new OffsetFetchRequestData().setRequireStable(requireStable).setGroups(List.of(group)),
                    throwOnFetchStableOffsetsUnsupported);
        } catch (ReflectiveOperationException e) {
            throw rethrow(e);
        }
    }

    /** {@code new OffsetFetchRequest.Builder(groupIdToTopicPartitionMap, requireStable, throwOnFetchStableOffsetsUnsupported)}. */
    static AbstractRequest.Builder<?> offsetFetch(Map<String, List<TopicPartition>> groups, boolean requireStable,
            boolean throwOnFetchStableOffsetsUnsupported) {
        try {
            return OffsetFetchRequest.Builder.class.getConstructor(Map.class, boolean.class, boolean.class)
                    .newInstance(groups, requireStable, throwOnFetchStableOffsetsUnsupported);
        } catch (NoSuchMethodException fourOne) {
            // The data the 3.x constructor built: a group per entry, in the map's order.
            var requestGroups = new ArrayList<OffsetFetchRequestData.OffsetFetchRequestGroup>();
            groups.forEach((groupId, partitions) ->
                    requestGroups.add(new OffsetFetchRequestData.OffsetFetchRequestGroup().setGroupId(groupId).setTopics(topics(partitions))));
            return offsetFetchForTopicNames(new OffsetFetchRequestData().setGroups(requestGroups).setRequireStable(requireStable),
                    throwOnFetchStableOffsetsUnsupported);
        } catch (ReflectiveOperationException e) {
            throw rethrow(e);
        }
    }

    private static AbstractRequest.Builder<?> offsetFetchForTopicNames(OffsetFetchRequestData data, boolean throwOnFetchStableOffsetsUnsupported) {
        return (AbstractRequest.Builder<?>) invoke(required(OffsetFetchRequest.Builder.class, "forTopicNames",
                OffsetFetchRequestData.class, boolean.class), null, data, throwOnFetchStableOffsetsUnsupported);
    }

    /** As the 3.x builders group partitions: a topic per name, its partitions in order; null (all partitions) stays null. */
    private static List<OffsetFetchRequestData.OffsetFetchRequestTopics> topics(List<TopicPartition> partitions) {
        if (partitions == null) {
            return null;
        }
        var byName = new LinkedHashMap<String, OffsetFetchRequestData.OffsetFetchRequestTopics>();
        for (TopicPartition partition : partitions) {
            byName.computeIfAbsent(partition.topic(), name -> new OffsetFetchRequestData.OffsetFetchRequestTopics().setName(name))
                    .partitionIndexes().add(partition.partition());
        }
        return new ArrayList<>(byName.values());
    }

    /** The error and offset of one partition of an OffsetFetch answer: {@code OffsetFetchResponse.PartitionData}'s two fields. */
    record FetchedOffset(short error, long offset) {}

    /**
     * {@code response.groupLevelError(groupId)} (which is {@code response.error()} when the answer carries a top-level error, as
     * versions 2 to 7 do); on 4.1 and later the error of {@code response.group(groupId)}.
     */
    static short groupError(OffsetFetchResponse response, String groupId) {
        Optional<Method> groupLevelError = optional(OffsetFetchResponse.class, "groupLevelError", String.class);
        if (groupLevelError.isPresent()) {
            return ((org.apache.kafka.common.protocol.Errors) invoke(groupLevelError.get(), response, groupId)).code();
        }
        return group(response, groupId).errorCode();
    }

    /** {@code response.error()}: the top-level error of a single-group answer; on 4.1 and later that of its one group. */
    static short topLevelError(OffsetFetchResponse response, String groupId) {
        Optional<Method> error = optional(OffsetFetchResponse.class, "error");
        if (error.isPresent()) {
            return ((org.apache.kafka.common.protocol.Errors) invoke(error.get(), response)).code();
        }
        return group(response, groupId).errorCode();
    }

    /** {@code response.partitionDataMap(groupId).get(partition)}; empty when the answer names no such partition. */
    static Optional<FetchedOffset> partition(OffsetFetchResponse response, String groupId, TopicPartition partition) {
        Optional<Method> partitionDataMap = optional(OffsetFetchResponse.class, "partitionDataMap", String.class);
        if (partitionDataMap.isPresent()) {
            Object data = ((Map<?, ?>) invoke(partitionDataMap.get(), response, groupId)).get(partition);
            if (data == null) {
                return Optional.empty();
            }
            try {
                var error = (org.apache.kafka.common.protocol.Errors) data.getClass().getField("error").get(data);
                return Optional.of(new FetchedOffset(error.code(), data.getClass().getField("offset").getLong(data)));
            } catch (ReflectiveOperationException e) {
                throw rethrow(e);
            }
        }
        OffsetFetchResponseData.OffsetFetchResponseGroup group = group(response, groupId);
        if (group.topics() == null) {
            return Optional.empty();
        }
        return group.topics().stream().filter(t -> partition.topic().equals(t.name()))
                .flatMap(t -> t.partitions().stream())
                .filter(p -> p.partitionIndex() == partition.partition())
                .findFirst()
                .map(p -> new FetchedOffset(p.errorCode(), p.committedOffset()));
    }

    private static OffsetFetchResponseData.OffsetFetchResponseGroup group(OffsetFetchResponse response, String groupId) {
        return (OffsetFetchResponseData.OffsetFetchResponseGroup) invoke(required(OffsetFetchResponse.class, "group", String.class),
                response, groupId);
    }

    /** {@code MemoryRecords.withRecords(CURRENT_MAGIC_VALUE, Compression.NONE, new SimpleRecord(value))}. */
    static Object records(String value) {
        return invoke(WITH_RECORDS, null, CURRENT_MAGIC_VALUE, Compression.NONE, simpleRecords(value));
    }

    /**
     * {@code MemoryRecords.withTransactionalRecords(CURRENT_MAGIC_VALUE, 0L, Compression.NONE, producerId, epoch, sequence,
     * NO_PARTITION_LEADER_EPOCH, new SimpleRecord(value))}.
     */
    static Object transactionalRecords(long producerId, short epoch, int sequence, String value) {
        return invoke(WITH_TRANSACTIONAL_RECORDS, null, CURRENT_MAGIC_VALUE, 0L, Compression.NONE, producerId, epoch, sequence,
                NO_PARTITION_LEADER_EPOCH, simpleRecords(value));
    }

    /** {@code partition.setRecords(records)}, for records made by {@link #records} or {@link #transactionalRecords}. */
    static ProduceRequestData.PartitionProduceData withRecords(ProduceRequestData.PartitionProduceData partition, Object records) {
        return (ProduceRequestData.PartitionProduceData) invoke(SET_RECORDS, partition, records);
    }

    private static Object simpleRecords(String value) {
        Object array = Array.newInstance(SIMPLE_RECORD, 1);
        try {
            Array.set(array, 0, SIMPLE_RECORD.getConstructor(byte[].class).newInstance((Object) value.getBytes(StandardCharsets.UTF_8)));
        } catch (ReflectiveOperationException e) {
            throw rethrow(e);
        }
        return array;
    }

    /** {@code org.apache.kafka.common.record.<name>} up to 4.2, {@code org.apache.kafka.common.record.internal.<name>} from 4.3. */
    private static Class<?> recordClass(String name) {
        for (String pkg : List.of("org.apache.kafka.common.record.", "org.apache.kafka.common.record.internal.")) {
            try {
                return Class.forName(pkg + name, false, LOADER);
            } catch (ClassNotFoundException absent) {
                // The other client line.
            }
        }
        throw new IllegalStateException("kafka-clients has no " + name + " in either record package");
    }

    private static Method firstOf(Class<?> type, String name, Class<?>[]... signatures) {
        for (Class<?>[] signature : signatures) {
            Optional<Method> method = optional(type, name, signature);
            if (method.isPresent()) {
                return method.get();
            }
        }
        throw new IllegalStateException("kafka-clients has no " + type.getName() + "." + name + " of a known signature");
    }

    private static Method required(Class<?> type, String name, Class<?>... parameters) {
        return optional(type, name, parameters)
                .orElseThrow(() -> new IllegalStateException("kafka-clients has no " + type.getName() + "." + name));
    }

    private static Optional<Method> optional(Class<?> type, String name, Class<?>... parameters) {
        try {
            return Optional.of(type.getMethod(name, parameters));
        } catch (NoSuchMethodException absent) {
            return Optional.empty();
        }
    }

    private static <T> T construct(Class<T> type, Class<?>[] parameters, Object... arguments) {
        try {
            return type.getConstructor(parameters).newInstance(arguments);
        } catch (ReflectiveOperationException e) {
            throw rethrow(e);
        }
    }

    private static Object invoke(Method method, Object target, Object... arguments) {
        try {
            return method.invoke(target, arguments);
        } catch (IllegalAccessException e) {
            throw new IllegalStateException("kafka-clients " + method + " is not accessible", e);
        } catch (InvocationTargetException e) {
            throw rethrow(e);
        }
    }

    /** What kafka-clients threw, as the direct call would have thrown it. */
    private static RuntimeException rethrow(ReflectiveOperationException e) {
        Throwable cause = e instanceof InvocationTargetException invocation ? invocation.getCause() : e;
        if (cause instanceof RuntimeException runtime) {
            throw runtime;
        }
        if (cause instanceof Error error) {
            throw error;
        }
        throw new IllegalStateException(cause);
    }
}
