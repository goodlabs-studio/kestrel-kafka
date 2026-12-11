// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors;

import studio.goodlabs.kafka.kestrel.api.ActorExecutorProvider;
import studio.goodlabs.kafka.kestrel.api.OperationBinding;

/**
 * The optional Apache Kafka Java-client provider for managed execution. Register it explicitly with
 * {@code Kestrel.builder().actorExecutor(new KafkaActorExecutorProvider())} or in the host's allowlist; nothing discovers
 * it. Its descriptor declares the client library actually used; which plans it can execute is answered per plan by
 * {@code validateManaged}, never by this declaration.
 */
public final class KafkaActorExecutorProvider implements ActorExecutorProvider {
    /** Exact identity of this provider revision. A changed set of supported operations is a new revision. */
    public static final Reference REFERENCE = new Reference("apache-kafka-java-client", "1");
    private final Descriptor descriptor = new Descriptor(REFERENCE,
            "Apache Kafka Java client: native producer and direct-consumer operations", new KafkaActorExecutor().clientProfile());

    @Override public Descriptor descriptor() { return descriptor; }
    @Override public OperationBinding create() { return new KafkaActorExecutor(); }
}
