// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;

/**
 * Executes a scenario's steps and assertions on a session that has already passed the
 * capability gate. {@link StepScenarioRunner} is the step engine; {@link ScenarioExecutionService}
 * takes a runner so the gate and lifecycle stay separate from execution.
 *
 * <p>A runner may close the session once it has finished with the cluster (the step engine does,
 * because closing is how a backend says its trace is complete); the service closes it again, which
 * is a no-op.
 *
 * <p>Support and applicability are settled before a runner is called, so it must not return
 * {@code Unsupported} or {@code Inapplicable}; the service reports either as an
 * {@code InfrastructureError}. A runner that finds a capability missing mid-run throws
 * {@code BackendError.CapabilityMissing}, which is handled the same way.
 */
@FunctionalInterface
public interface ScenarioRunner {

    ScenarioOutcome run(Scenario scenario, ClusterSession session);

    /** Like {@link #run(Scenario, ClusterSession)}, recording what becomes of each step into {@code progress} when the runner has steps to report. */
    default ScenarioOutcome run(Scenario scenario, ClusterSession session, studio.goodlabs.kafka.kestrel.application.port.in.StepProgress progress) {
        return run(scenario, session);
    }

    /**
     * Whether the definition of the scenario (already resolved to its variant, if it had any) can be run as described
     * at all: an {@code Invalid} outcome if it cannot. Asked by the service before any backend is, so that a
     * definition-stage {@code Invalid} takes precedence over {@code Inapplicable} and {@code Unsupported} (DEC-D16:
     * the scenario is rejected before it is negotiated for). It must not touch a backend. Empty by default.
     */
    default java.util.Optional<ScenarioOutcome> validate(Scenario scenario) {
        return java.util.Optional.empty();
    }

    /**
     * Whether this runner checks the scenario's runtime premises itself, on a trace it knows to be
     * complete, and reports a violated one as {@code Invalid} before it evaluates assertions
     * (ADR-0007, ADR-0012). The service does not check premises on a runner's behalf: a premise
     * needs the run's own trace, and only the runner knows when that trace is complete and whole.
     * A scenario with premises given to a runner that does not is {@code Unsupported(PREFLIGHT)},
     * never passed.
     */
    default boolean verifiesPremises() {
        return false;
    }
}
