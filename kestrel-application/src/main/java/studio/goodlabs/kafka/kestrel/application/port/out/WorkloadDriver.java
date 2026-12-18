// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.out;

import studio.goodlabs.kafka.kestrel.application.port.Consumer;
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
 * the runner bounds its join but cannot stop code that ignores the interrupt.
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

    /**
     * The workload's own account of itself is unusable as evidence: a receipt it was required to return is missing, malformed or
     * contradicts what it was asked to do. The run ends {@code Invalid} (an omitted or inadmissible consumer observation), never
     * {@code InfrastructureError} (the workload failing to run) and never a pass. Any other exception a workload throws is the latter.
     */
    final class Rejected extends RuntimeException {
        private static final long serialVersionUID = 1L;

        public Rejected(String message) { super(message); }

        public Rejected(String message, Throwable cause) { super(message, cause); }
    }

    /** The selected run's mandatory checkpoints. Only the workload thread may arrive. */
    @Consumer
    interface Checkpoints {
        java.util.List<String> names();

        /** Declare all workload traffic quiescent and wait for explicit permission to resume. */
        void checkpoint(String name) throws InterruptedException;

        /**
         * The run's own time, the one its deadlines are measured against: what an engine uses to perform and to measure an elapsed-time
         * obligation (operation and evidence algebra F7). It is the engine's, never the workload's claim; a run under test is given a
         * clock the test controls, so an interval passes by advancing it and not by waiting.
         */
        default RunTime time() { return RunTime.SYSTEM; }

        /**
         * The controller endpoint the run's cluster presents, for a workload whose plan has an exchange that addresses the controller directly ({@code ClusterSession#controllerEndpoints()});
         * empty when the session presents none. Part of the run's context beside its time, handed over only by the run that owns the session.
         */
        default java.util.Optional<BootstrapEndpoints> controllerEndpoints() { return java.util.Optional.empty(); }
    }

    /** The monotonic time of one run and the one wait an engine performs on it. */
    @Consumer
    interface RunTime {
        /** The system clock, for a run that was not given another. */
        RunTime SYSTEM = new RunTime() {
            @Override public long nanoTime() { return System.nanoTime(); }

            @Override public void sleepUntil(long deadlineNanos) throws InterruptedException {
                long left;
                while ((left = deadlineNanos - System.nanoTime()) > 0) java.util.concurrent.TimeUnit.NANOSECONDS.sleep(left);
            }
        };

        /** A monotonic reading; only differences between two readings of one run mean anything. */
        long nanoTime();

        /** Returns once {@link #nanoTime()} has reached {@code deadlineNanos} (an absolute reading of this run's time); an interrupt ends the wait. */
        void sleepUntil(long deadlineNanos) throws InterruptedException;
    }

    /** A workload that participates in the same execution lifecycle, with intermediate checkpoints. */
    @FunctionalInterface
    interface Cooperative extends WorkloadDriver {
        WorkloadObservations run(BootstrapEndpoints endpoints, Checkpoints checkpoints) throws Exception;

        @Override
        default WorkloadObservations run(BootstrapEndpoints endpoints) throws Exception {
            throw new IllegalStateException("a cooperative workload requires a run-owned checkpoint controller");
        }
    }
}
