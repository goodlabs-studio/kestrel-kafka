// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.util.Optional;
import java.util.function.Consumer;
import studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorReportContract;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;

/** Proposed composition-root wiring shared by Kestrel and the host, not a consumer scenario engine.
 * Move the existing actor-driver and admission logic here; do not implement a parallel runner. */
public final class ManagedActorExecution {
    private ManagedActorExecution() {}

    /** Pure admission. No client, backend, or process may be opened. */
    public static Optional<ScenarioOutcome> validate(PortableScenario definition, RunOptions options, ActorExecutor executor) {
        throw new UnsupportedOperationException("proposed shared managed admission is not implemented");
    }

    /** Canonical plan order, checkpoint coordination and receipt admission. Deliver the typed completion
     * only after validation and successful session cleanup; on failure, never publish a successful claim. */
    public static WorkloadDriver.Cooperative driver(ActorWorkload plan, ActorExecutor executor,
            Consumer<ActorReportContract.Completion> completed) {
        throw new UnsupportedOperationException("proposed shared managed driver is not implemented");
    }
}
