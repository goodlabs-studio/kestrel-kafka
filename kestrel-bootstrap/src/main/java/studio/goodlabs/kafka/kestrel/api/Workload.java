// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;

/**
 * Typed native workload. A callback is Java-only and is not a portable remote definition.
 *
 * <p>The runner calls {@link #run} once, on a thread it owns, when the scenario starts the workload, and expects the
 * run to end when it returns. The run is cancelled by interrupting that thread, so a workload must not swallow
 * interruption and should stop promptly; the engine cannot forcibly stop foreign code, and a workload that does not stop is
 * an {@code InfrastructureError}, never a pass. If {@code run} throws, or returns {@code null}, the run is an
 * {@code InfrastructureError}. The returned report is the workload's claim, not evidence of client traffic: the
 * verdict is judged on the backend's recorded trace.
 *
 * @param <R> the report type the scenario's native definition expects
 */
@FunctionalInterface
public interface Workload<R extends WorkloadObservations> {
    /**
     * Drives ordinary Kafka client traffic against the published endpoints and returns what it observed. The workload owns the
     * clients it creates and must release them itself.
     *
     * @throws Exception any failure; it ends the run as an infrastructure error
     */
    R run(Context context) throws Exception;
    /** The client the workload really is, used to check the scenario's compatibility requirements. A declaration, not
     * proof of traffic. The default is undeclared, against which every client requirement of the scenario is indeterminate;
     * a profile that differs from the one the scenario's compatibility was settled with is {@code Invalid}. */
    default ClientProfile clientProfile() { return ClientProfile.undeclared(); }
    /**
     * What the runner gives a workload.
     *
     * @param endpoints the bootstrap endpoints of the cluster under test
     * @param checkpoints the run's cooperative checkpoints, for a scenario that declares any
     */
    record Context(BootstrapEndpoints endpoints, WorkloadDriver.Checkpoints checkpoints) {}
}
