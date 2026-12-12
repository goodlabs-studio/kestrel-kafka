// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.junit5;

import java.time.Duration;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.RunHandle;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;

/**
 * The outcome policy of a {@link KestrelTest} over the {@link studio.goodlabs.kafka.kestrel.api.Kestrel} facade, as a test method
 * parameter. It adds no way to execute: a request is built and started on the facade (which the test receives beside this), and this
 * maps the terminal result as ADR-0008 does. A call returns only when the run {@code Passed}; every other outcome is thrown or aborts
 * the test as the table says, so a test that ignores the return value cannot pass on a scenario that was not verified.
 *
 * <p>The mapping is the one every consumer gets: {@code Failed} is {@link ScenarioFailedError}; {@code Invalid} is
 * {@link ScenarioNotVerifiedError} and is never skippable; {@code Unsupported} and {@code Inapplicable} are {@link ScenarioNotVerifiedError}
 * by default and abort the test ({@code TestAbortedException}) only under the explicit {@code unsupported} and {@code inapplicable}
 * policies of the annotation; {@code InfrastructureError} is {@link ScenarioInfrastructureException} and {@code Cancelled} is
 * {@link ScenarioCancelledException}. The KESTREL outcome is never rewritten.
 */
public interface Scenarios {

    /**
     * The facade's default target: the backend and options the annotation names. A request names where it runs, and
     * {@code ExecutionRequest.of(definition).on(scenarios.target())} is the one a test means.
     */
    ExecutionTarget target();

    /**
     * Maps the terminal result of a run the test started on the facade (a {@code RunHandle}'s or an {@code ExternalRun}'s
     * {@code await}), and returns it only when it {@code Passed}.
     *
     * @throws ScenarioFailedError the run ended and an assertion did not hold, or its deadline passed
     * @throws ScenarioNotVerifiedError unsupported, inapplicable or invalid, when the policy does not abort
     * @throws ScenarioInfrastructureException the backend could not run or observe it
     * @throws ScenarioCancelledException the run was cancelled
     * @throws org.opentest4j.TestAbortedException unsupported or inapplicable, when the policy aborts
     */
    <R extends WorkloadObservations> RunHandle.Result<R> require(RunHandle.Result<R> result);

    /**
     * Starts the request on the facade, awaits it and requires it to have passed. The wait is bounded by the definition's own deadline
     * plus the request's cleanup bound plus a fixed margin, so a run that reaches its deadline ends as {@code Failed} (a deadline) before
     * the wait gives up.
     *
     * @throws ScenarioWaitTimeoutException the wait ended before the run did: not an outcome, and the run was cancelled and closed
     * @see #require(RunHandle.Result) for the outcomes thrown
     */
    <R extends WorkloadObservations> RunHandle.Result<R> run(ExecutionRequest.Hosted<R> request);

    /** As {@link #run(ExecutionRequest.Hosted)}, with the wait bounded by {@code awaitBound}, which is a wait and never a run deadline. */
    <R extends WorkloadObservations> RunHandle.Result<R> run(ExecutionRequest.Hosted<R> request, Duration awaitBound);
}
