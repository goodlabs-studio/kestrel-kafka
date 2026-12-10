// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import java.lang.reflect.InvocationTargetException;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.utils.AppInfoParser;

/**
 * Reads the producer ID and epoch a native transactional producer itself holds. The Kafka public API exposes neither, and the
 * experiment judges the client's own claim against the broker trace, so the only sound source is the client: substituting what the
 * broker observed would make that comparison circular.
 *
 * <p>This is the one place that reaches into Kafka client internals (the private {@code transactionManager} field and its
 * {@code producerIdAndEpoch()} method). It is bound to a stated client series, checks it first, and fails explicitly, never with a
 * made-up identity, when the runtime differs or the internals have moved. It reads, and never changes, client state. Nothing outside
 * the Kafka adapter sees this, and it is not a general facility for client internals.
 */
final class ProducerIdentityProbe {
    /** The kafka-clients series whose internals this reads; the pinned client is 3.9.2. */
    static final String SUPPORTED_SERIES = "3.9.";

    /** What the client holds: both are -1 until it has initialized its transactional identity. */
    record Identity(long producerId, int epoch) {}

    private ProducerIdentityProbe() {}

    static Identity read(KafkaProducer<?, ?> producer) {
        return read(producer, AppInfoParser.getVersion());
    }

    /** The client version is a parameter so the incompatibility path can be exercised without another client on the classpath. */
    static Identity read(KafkaProducer<?, ?> producer, String clientVersion) {
        if (clientVersion == null || !clientVersion.startsWith(SUPPORTED_SERIES))
            throw new IllegalStateException("native producer identity observation reads internals of kafka-clients " + SUPPORTED_SERIES
                    + "x; this runtime has " + clientVersion);
        try {
            var field = KafkaProducer.class.getDeclaredField("transactionManager");
            field.setAccessible(true);
            var manager = field.get(producer);
            if (manager == null) throw new IllegalStateException("the producer is not transactional, so it holds no transactional identity");
            var method = manager.getClass().getDeclaredMethod("producerIdAndEpoch");
            method.setAccessible(true);
            var identity = method.invoke(manager);
            long producerId = identity.getClass().getField("producerId").getLong(identity);
            int epoch = identity.getClass().getField("epoch").getShort(identity);
            return new Identity(producerId, epoch);
        } catch (NoSuchFieldException | NoSuchMethodException | IllegalAccessException | InvocationTargetException | RuntimeException moved) {
            if (moved instanceof IllegalStateException explicit) throw explicit;
            throw new IllegalStateException("kafka-clients " + clientVersion + " no longer exposes the producer identity where "
                    + SUPPORTED_SERIES + "x does (" + moved + "); native producer identity observation cannot be executed", moved);
        }
    }
}
