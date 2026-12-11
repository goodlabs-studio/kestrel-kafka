// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors;

import java.util.Optional;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal.KafkaActorSession;
import studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal.KafkaClientsCompat;
import studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal.NativeActorSupport;
import studio.goodlabs.kafka.kestrel.api.ActorExecutor;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;

/** Optional Apache Kafka Java-client executor. Its preflight describes the actual supported
 * operations, not all structurally admissible actor reports. Clients are isolated per run. */
public final class KafkaActorExecutor implements ActorExecutor {
    @Override public ClientProfile clientProfile() {
        return ClientProfile.declared("apache-kafka-java/" + KafkaClientsCompat.clientsVersion(), Set.of());
    }
    @Override public Optional<String> unsupported(PortableScenario definition, ExecutionTarget target) {
        return NativeActorSupport.unsupported(definition, target);
    }
    @Override public Session open(ActorWorkload plan, BootstrapEndpoints endpoints) {
        return new KafkaActorSession(plan, endpoints);
    }
}
