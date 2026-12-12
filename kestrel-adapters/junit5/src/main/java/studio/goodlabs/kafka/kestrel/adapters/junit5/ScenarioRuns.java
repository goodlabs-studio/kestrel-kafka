// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.junit5;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.TimeoutException;
import studio.goodlabs.kafka.kestrel.api.DefinitionSource;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.RunHandle;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.outcome.InapplicablePolicy;
import studio.goodlabs.kafka.kestrel.domain.outcome.SuitePolicy;

/** {@link Scenarios} over the test's facade: it starts nothing of its own and maps the outcome of what the facade ran. */
final class ScenarioRuns implements Scenarios {

    /** Added to the run's own deadline and cleanup bound, so that the deadline is the run's to report and not this wait's. */
    static final Duration WAIT_MARGIN = Duration.ofSeconds(30);

    private final Kestrel kestrel;
    private final ExecutionTarget target;
    private final SuitePolicy unsupported;
    private final InapplicablePolicy inapplicable;

    ScenarioRuns(Kestrel kestrel, ExecutionTarget target, SuitePolicy unsupported, InapplicablePolicy inapplicable) {
        this.kestrel = Objects.requireNonNull(kestrel, "kestrel");
        this.target = Objects.requireNonNull(target, "target");
        this.unsupported = Objects.requireNonNull(unsupported, "unsupported");
        this.inapplicable = Objects.requireNonNull(inapplicable, "inapplicable");
    }

    @Override
    public ExecutionTarget target() {
        return target;
    }

    @Override
    public <R extends WorkloadObservations> RunHandle.Result<R> require(RunHandle.Result<R> result) {
        return require("the run", result);
    }

    @Override
    public <R extends WorkloadObservations> RunHandle.Result<R> run(ExecutionRequest.Hosted<R> request) {
        Objects.requireNonNull(request, "request");
        Duration deadline = scenarioOf(request).deadline();
        return run(request, deadline.plus(request.policy().cleanupBound()).plus(WAIT_MARGIN));
    }

    @Override
    public <R extends WorkloadObservations> RunHandle.Result<R> run(ExecutionRequest.Hosted<R> request, Duration awaitBound) {
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(awaitBound, "awaitBound");
        String name = scenarioOf(request).name();
        try {
            return require(name, kestrel.scenarios().run(request, awaitBound));
        } catch (TimeoutException e) {
            throw new ScenarioWaitTimeoutException("scenario '" + name + "' did not end within the wait of " + awaitBound
                    + " (a wait, not a run deadline); the run was cancelled and closed");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while waiting for scenario '" + name + "'; the run was cancelled and closed", e);
        }
    }

    private <R extends WorkloadObservations> RunHandle.Result<R> require(String name, RunHandle.Result<R> result) {
        OutcomeMapping.map(name, result.scenario(), unsupported, inapplicable);
        return result;
    }

    private static studio.goodlabs.kafka.kestrel.domain.scenario.Scenario scenarioOf(ExecutionRequest.Hosted<?> request) {
        DefinitionSource definition = request.definition();
        if (definition instanceof DefinitionSource.Portable portable) {
            return portable.definition().scenario();
        }
        return ((DefinitionSource.Native<?>) definition).definition().scenario();
    }
}
