// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.out;

import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;

/**
 * The application under test, supplied by the caller: it drives ordinary Kafka client traffic at
 * a session's cluster and reports what the application saw. Application-specific traffic and
 * recovery assertions stay outside the core; the core only starts the workload, bounds it and
 * hands what it reports to the scenario's {@code ApplicationAssertion}s.
 *
 * <p>The scenario runner starts the workload on its own thread, at the point
 * {@code StepScenarioRunner} documents, and interrupts that thread when the run ends for any
 * reason. Cancellation is cooperative: {@link #run} must stop promptly when interrupted, because
 * the runner does not wait for the thread and cannot stop code that ignores the interrupt.
 */
public interface WorkloadDriver {

    /**
     * The client the workload uses, declared before execution (ADR-0007). It is a claim, not
     * evidence: the runner only checks it against the profile the scenario's compatibility
     * requirements were evaluated with, since a requirement settled against one client says
     * nothing about another. Undeclared by default.
     */
    default ClientProfile clientProfile() {
        return ClientProfile.undeclared();
    }

    /**
     * Runs the workload to completion against {@code endpoints} and returns what the application
     * observed. Returning means the workload is finished: the runner then ends the cluster's
     * recording and evaluates the assertions. An exception means the workload itself failed,
     * which is an infrastructure error and never a pass or an assertion failure, and so is a
     * {@code null} result: a workload that reports nothing supplies no evidence. A client that saw
     * an injected fault is reporting an observation, not failing.
     */
    WorkloadObservations run(BootstrapEndpoints endpoints) throws Exception;
}
