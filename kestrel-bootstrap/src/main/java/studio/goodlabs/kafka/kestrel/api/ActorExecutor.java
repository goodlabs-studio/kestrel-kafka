// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.util.List;
import java.util.Optional;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;

/** Native client I/O for a portable actor plan. The engine owns action ordering, checkpoint
 * rendezvous, report admission, independent witnesses and the verdict. An executor must not
 * choose actions by catalogue identity or turn expected values into observations. */
public interface ActorExecutor {
    ClientProfile clientProfile();

    /** Pure preflight over the entire plan and target: no clients, network or backend creation.
     * Return an explanation for an unsupported action, actor profile or target configuration. */
    Optional<String> unsupported(PortableScenario definition, ExecutionTarget target);

    /** Called once on the run-owned workload thread, after endpoint publication. Open failure
     * must clean up any partially created resources. A fresh session owns all of its clients. */
    Session open(ActorWorkload plan, BootstrapEndpoints endpoints) throws Exception;

    interface Session extends AutoCloseable {
        /** Execute one declared non-checkpoint action, under the stable id the plan gave it; a receipt answers to that id.
         * A return means the operation has met its native execution contract, including actual
         * asynchronous submission for queue operations. Throw on unexpected failure; never
         * turn cancellation or a local wait timeout into an observed Kafka response. */
        void execute(ActionId id, ActorWorkload.Action action) throws Exception;

        /** Immutable actual typed client claims. Called only after all actions complete. */
        List<WorkloadObservations> reports();

        /** Bounded cleanup, including on interruption. Must not synthesize successful receipts. */
        @Override void close();
    }
}
