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
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.OperationBinding;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.OperationRequest;

/** The managed executor KESTREL provides: an {@link OperationBinding} over the Apache Kafka Java client. Its preflight describes the actual
 * supported operations, not all structurally admissible actor reports. It declares no product intervention (it has no product to act on),
 * so a plan with intervention checkpoints is refused at preflight by the same capability check a consumer's binding meets, and it is
 * bound to a consumer's own intervention-capable binding instead. Clients are isolated per run. */
public final class KafkaActorExecutor implements OperationBinding {
    @Override public ClientProfile clientProfile() {
        return ClientProfile.declared("apache-kafka-java/" + KafkaClientsCompat.clientsVersion(), Set.of());
    }
    @Override public Capabilities capabilities() {
        // Which operations it performs is answered per plan by unsupported(), which is finer than a set of action kinds.
        return Capabilities.OPERATIONS_ONLY;
    }
    @Override public Optional<String> unsupported(OperationRequest request, ExecutionTarget target) {
        return NativeActorSupport.unsupported(request, target);
    }
    @Override public Session open(ActorWorkload plan, BootstrapEndpoints endpoints, BindingContext context) {
        return new KafkaActorSession(plan, endpoints);
    }
}
