// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.util.List;
import java.util.Optional;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.OperationBinding;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.OperationRequest;

/**
 * The negative control of a consumer that performs every operation it is handed and reports none of them: whatever the cluster then shows, KESTREL cannot tell
 * the run from one whose operations were skipped, so the verdict is {@code Invalid} and never a pass. It wraps any binding and changes nothing but what is reported.
 */
final class UnreportingBinding implements OperationBinding {
    private final OperationBinding delegate;

    UnreportingBinding(OperationBinding delegate) { this.delegate = delegate; }

    @Override public ClientProfile clientProfile() { return delegate.clientProfile(); }

    @Override public Capabilities capabilities() { return delegate.capabilities(); }

    @Override public Optional<String> unsupported(OperationRequest request, ExecutionTarget target) { return delegate.unsupported(request, target); }

    @Override public Session open(ActorWorkload plan, BootstrapEndpoints endpoints, BindingContext context) throws Exception {
        var performing = delegate.open(plan, endpoints, context);
        return new Session() {
            @Override public void execute(ActionId id, ActorWorkload.Action inputs) throws Exception { performing.execute(id, inputs); }
            @Override public InterventionReceipt intervene(InterventionContext intervention) throws Exception { return performing.intervene(intervention); }
            @Override public List<WorkloadObservations> reports() { return List.of(); }
            @Override public void close() { performing.close(); }
        };
    }
}
