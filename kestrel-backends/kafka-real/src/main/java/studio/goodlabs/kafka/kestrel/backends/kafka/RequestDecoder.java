// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.kafka;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.requests.ProduceRequest;
import org.apache.kafka.common.requests.RequestHeader;
import studio.goodlabs.kafka.kestrel.domain.event.PartitionReference;
import studio.goodlabs.kafka.kestrel.domain.event.ProducerIdentity;
import studio.goodlabs.kafka.kestrel.domain.event.TopicReference;

/**
 * Reads a request frame with the Kafka client's own protocol classes, so the version-dependent layout is
 * Kafka's, not ours. A frame whose API or version these classes do not know is <em>not</em> attributed: it is
 * relayed untouched and only its correlation id is read (every request header version carries it at the same
 * place), so its response can still be matched and relayed. Nothing is ever guessed about an unknown request.
 */
final class RequestDecoder {

    /** How many partitions and batches an event lists before it says it was cut (ADR-0006). */
    static final int EVENT_LIST_BOUND = 64;

    /** A request as the interposer understands it; {@code attributed} is false for a frame it could not decode. */
    record Decoded(
            boolean attributed,
            int correlationId,
            short apiKey,
            short version,
            int frameBytes,
            Optional<Produce> produce,
            Optional<ProduceRequest> produceRequest) {

        static Decoded unattributed(int correlationId, short apiKey, short version, int frameBytes) {
            return new Decoded(false, correlationId, apiKey, version, frameBytes, Optional.empty(), Optional.empty());
        }
    }

    /**
     * What a Produce request carries that a rule or an observation uses. {@code partitions} is what an observation event lists, cut to
     * {@link #EVENT_LIST_BOUND}; {@code matchable} is <em>every</em> partition the request addresses, which is what a rule selects
     * against: the bound of an observation never decides which requests a fault applies to.
     */
    record Produce(
            short acks,
            List<PartitionReference> partitions,
            boolean partitionsTruncated,
            ProducerIdentity producer,
            List<PartitionReference> matchable) {

        OptionalInt acksValue() {
            return OptionalInt.of(acks);
        }
    }

    /** The frame without its 4-byte length prefix. */
    static Decoded decode(byte[] frame) {
        if (frame.length < 8) {
            throw new IllegalArgumentException("a request frame has at least a header of 8 bytes: " + frame.length);
        }
        ByteBuffer buffer = ByteBuffer.wrap(frame);
        short apiKeyId = buffer.getShort(0);
        short version = buffer.getShort(2);
        int correlationId = buffer.getInt(4);
        ApiKeys api;
        try {
            api = ApiKeys.forId(apiKeyId);
        } catch (IllegalArgumentException unknownApi) {
            return Decoded.unattributed(correlationId, apiKeyId, version, frame.length);
        }
        if (!api.isVersionSupported(version)) {
            return Decoded.unattributed(correlationId, apiKeyId, version, frame.length);
        }
        if (api != ApiKeys.PRODUCE) {
            return new Decoded(true, correlationId, apiKeyId, version, frame.length, Optional.empty(), Optional.empty());
        }
        try {
            ByteBuffer body = ByteBuffer.wrap(frame);
            RequestHeader.parse(body);
            // AbstractRequest.parseRequest, through KafkaClientsCompat: its parameter is a ByteBuffer on 3.x and a Readable on 4.x.
            ProduceRequest request = (ProduceRequest) KafkaClientsCompat.parseRequest(api, version, body);
            return new Decoded(true, correlationId, apiKeyId, version, frame.length, Optional.of(produce(request.data())),
                    Optional.of(request));
        } catch (RuntimeException undecodable) {
            // A frame of a known API that does not parse is relayed and left unattributed, never dropped or guessed.
            return Decoded.unattributed(correlationId, apiKeyId, version, frame.length);
        }
    }

    private static Produce produce(ProduceRequestData data) {
        List<PartitionReference> partitions = new ArrayList<>();
        List<PartitionReference> every = new ArrayList<>();
        List<ProducerIdentity.ProducedBatch> batches = new ArrayList<>();
        boolean partitionsTruncated = false;
        boolean batchesTruncated = false;
        long producerId = KafkaClientsCompat.NO_PRODUCER_ID;
        short producerEpoch = KafkaClientsCompat.NO_PRODUCER_EPOCH;
        boolean identified = false;
        for (ProduceRequestData.TopicProduceData topic : data.topicData()) {
            // Produce names its topic up to version 12. From version 13 (Kafka 4.1+, KIP-516) it carries a topic id and no name;
            // the id is recorded as it is, and the interposer names it from the broker's answer (resolve, TopicNames) before rules
            // are matched. An id the broker does not answer for stays unresolved, and a rule by name does not match it.
            TopicReference reference = topic.name() != null && !topic.name().isEmpty()
                    ? new TopicReference.Resolved(topic.name())
                    : new TopicReference.Unresolved(KafkaClientsCompat.topicId(topic).orElse("unnamed"));
            for (ProduceRequestData.PartitionProduceData partition : topic.partitionData()) {
                PartitionReference partitionReference = new PartitionReference(reference, partition.index());
                every.add(partitionReference);
                if (partitions.size() < EVENT_LIST_BOUND) {
                    partitions.add(partitionReference);
                } else {
                    partitionsTruncated = true;
                }
                for (KafkaClientsCompat.BatchHeader batch : KafkaClientsCompat.batches(partition)) {
                    if (!identified) {
                        producerId = batch.producerId();
                        producerEpoch = batch.producerEpoch();
                        identified = true;
                    }
                    if (batches.size() < EVENT_LIST_BOUND) {
                        batches.add(new ProducerIdentity.ProducedBatch(partitionReference, batch.baseSequence()));
                    } else {
                        batchesTruncated = true;
                    }
                }
            }
        }
        ProducerIdentity identity = new ProducerIdentity(
                producerId, producerEpoch, Optional.ofNullable(data.transactionalId()), batches, batchesTruncated);
        return new Produce(data.acks(), partitions, partitionsTruncated, identity, List.copyOf(every));
    }

    /**
     * The request with every topic it names only by id named as the broker answers for that id ({@link TopicNames}); a topic the
     * broker does not answer for stays unresolved. A request without such a topic is returned as it is.
     */
    static Decoded resolve(Decoded decoded, TopicNames names) {
        if (decoded.produce().isEmpty()) {
            return decoded;
        }
        Produce produce = decoded.produce().get();
        java.util.Set<String> ids = new java.util.LinkedHashSet<>();
        for (PartitionReference partition : produce.matchable()) {
            if (partition.topic() instanceof TopicReference.Unresolved unresolved) {
                ids.add(unresolved.id());
            }
        }
        if (ids.isEmpty()) {
            return decoded;
        }
        java.util.Map<String, String> answered = names.namesOf(ids);
        if (answered.isEmpty()) {
            return decoded;
        }
        java.util.function.UnaryOperator<PartitionReference> named = partition ->
                partition.topic() instanceof TopicReference.Unresolved unresolved && answered.containsKey(unresolved.id())
                        ? new PartitionReference(new TopicReference.Resolved(answered.get(unresolved.id())), partition.partition())
                        : partition;
        ProducerIdentity identity = produce.producer();
        ProducerIdentity namedIdentity = new ProducerIdentity(identity.producerId(), identity.producerEpoch(),
                identity.transactionalId(),
                identity.batches().stream()
                        .map(b -> new ProducerIdentity.ProducedBatch(named.apply(b.partition()), b.baseSequence()))
                        .toList(),
                identity.batchesTruncated());
        Produce namedProduce = new Produce(produce.acks(), produce.partitions().stream().map(named).toList(),
                produce.partitionsTruncated(), namedIdentity, produce.matchable().stream().map(named).toList());
        return new Decoded(decoded.attributed(), decoded.correlationId(), decoded.apiKey(), decoded.version(), decoded.frameBytes(),
                Optional.of(namedProduce), decoded.produceRequest());
    }

    private RequestDecoder() {}
}
