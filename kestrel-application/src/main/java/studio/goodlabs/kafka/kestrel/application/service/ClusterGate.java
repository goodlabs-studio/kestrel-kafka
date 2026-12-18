// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import java.util.LinkedHashSet;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;

/**
 * The part of getting a cluster that does not depend on what the cluster is for (ADR-0014): ask
 * the backend about the requirements before anything is provisioned, start a session, and check
 * that the session really has them. Whoever needs a cluster (the scenario service today) hands in
 * the specification and what it requires, and gets either a session that has passed every check
 * or the outcome that ends the attempt; the session of a stopped attempt is already closed.
 *
 * <p>Kafka compatibility and variant selection come before this and stay with
 * {@link CompatibilityGate}; running a scenario and verifying its premises come after it and stay
 * with the scenario path. The outcomes are the ones the scenario path has always produced: a miss
 * during preflight or while starting is {@code Unsupported}, cancellation is {@code Cancelled},
 * any other backend error is an {@code InfrastructureError}.
 */
final class ClusterGate {

    /** Where an attempt is, because a missing capability means different things at each. */
    enum Stage {
        PREFLIGHT,
        START,
        /** Negotiation succeeded: the cluster is in use and a rejection is a broken promise. */
        RUN
    }

    sealed interface Opening {
        /** A started session that has everything that was required. The caller closes it. */
        record Ready(ClusterSession session) implements Opening {}

        /** The attempt ended before a cluster could be used. */
        record Stopped(ScenarioOutcome outcome) implements Opening {}
    }

    /**
     * @param required what the caller needs; the gate adds what the specification itself derives, so
     *     no caller can under-negotiate a cluster by forgetting it
     * @param afterStart a check that needs the started session (the effective compatibility, for
     *     the scenario path); an outcome ends the attempt and closes the session
     */
    Opening open(
            ClusterBackend backend,
            ClusterSpecification cluster,
            Set<CapabilityRequirement> required,
            Function<ClusterSession, Optional<ScenarioOutcome>> afterStart) {
        Stage stage = Stage.PREFLIGHT;
        try {
            required = withDerived(cluster, required);
            Optional<ScenarioOutcome> refused = preflight(backend, cluster, required);
            if (refused.isPresent()) {
                return new Opening.Stopped(refused.get());
            }

            stage = Stage.START;
            ClusterSession session = backend.start(cluster);
            boolean ready = false;
            try {
                Set<CapabilityId> missing = session.runtimeCapabilities().missing(required);
                if (!missing.isEmpty()) {
                    return new Opening.Stopped(new ScenarioOutcome.Unsupported(
                            missing, UnsupportedStage.RUNTIME, "session does not support " + missing));
                }
                Optional<ScenarioOutcome> broken = afterStart.apply(session);
                if (broken.isPresent()) {
                    return new Opening.Stopped(broken.get());
                }
                ready = true;
                return new Opening.Ready(session);
            } finally {
                if (!ready) {
                    session.close();
                }
            }
        } catch (BackendError e) {
            return new Opening.Stopped(failed(e, stage));
        }
    }

    /** What the caller needs plus what the specification itself derives, so no caller can under-negotiate a cluster by forgetting it. */
    static Set<CapabilityRequirement> withDerived(ClusterSpecification cluster, Set<CapabilityRequirement> required) {
        Set<CapabilityRequirement> all = new LinkedHashSet<>(required);
        all.addAll(cluster.derivedRequirements());
        return Set.copyOf(all);
    }

    /**
     * The backend's static answer about {@code required} (already {@link #withDerived complete}): the one question both opening a
     * cluster and a preflight at target depth ask, before anything is provisioned. Empty means no refusal; a refusal is
     * {@code Unsupported(PREFLIGHT)}. A backend error is the caller's to map ({@link #failed}).
     */
    static Optional<ScenarioOutcome> preflight(
            ClusterBackend backend, ClusterSpecification cluster, Set<CapabilityRequirement> required) {
        PreflightResult preflight = backend.preflight(cluster, required);
        if (preflight instanceof PreflightResult.Unsupported unsupported) {
            return Optional.of(new ScenarioOutcome.Unsupported(
                    unsupported.missing(), UnsupportedStage.PREFLIGHT, unsupported.reason()));
        }
        return Optional.empty();
    }

    /**
     * What a backend error means at a stage. A missing capability is {@code Unsupported} only while
     * it is being negotiated; once negotiation succeeded, whichever capability it names, either the
     * backend broke a promise or the operation needed something that was not required, and
     * reporting that as {@code Unsupported} would let a suite that skips unsupported scenarios hide
     * a defect.
     *
     * <p>Every other kind, one added later included, is an {@code InfrastructureError} whose detail starts with
     * the kind's class name, so the kinds stay distinct (ADR-0004): {@code NotFound}, {@code AlreadyExists},
     * {@code InvalidArgument}, {@code ResourceExhausted}, {@code Unresolved}, {@code Unrecognised},
     * {@code Timeout}, {@code TransportFailure} and the rest. A backend's {@code InvalidArgument} during an
     * admitted run is not {@code Invalid}: {@code Invalid} says the scenario or its configuration is wrong, which
     * a backend cannot always tell, so it is an infrastructure error until a caller can show otherwise.
     */
    static ScenarioOutcome failed(BackendError error, Stage stage) {
        if (error.getSuppressed().length != 0) {
            // A typed refusal/cancellation is not the whole outcome when releasing resources also failed.
            // Preserve the original failure and all cleanup diagnostics rather than permitting a skip.
            StringBuilder detail = new StringBuilder(error.getClass().getSimpleName()).append(": ").append(error.getMessage());
            for (Throwable cleanup : error.getSuppressed()) {
                detail.append("; suppressed: ").append(cleanup.getClass().getSimpleName()).append(": ").append(cleanup.getMessage());
            }
            return new ScenarioOutcome.InfrastructureError(detail.toString());
        }
        if (error instanceof BackendError.CapabilityMissing missing) {
            return switch (stage) {
                case PREFLIGHT ->
                    new ScenarioOutcome.Unsupported(missing.missing(), UnsupportedStage.PREFLIGHT, missing.getMessage());
                case START ->
                    new ScenarioOutcome.Unsupported(missing.missing(), UnsupportedStage.RUNTIME, missing.getMessage());
                case RUN ->
                    new ScenarioOutcome.InfrastructureError("capability rejected after negotiation succeeded "
                            + "(a backend contract violation, or an operation the scenario did not require): "
                            + missing.missing() + ": " + missing.getMessage());
            };
        }
        if (error instanceof BackendError.Cancelled) {
            return new ScenarioOutcome.Cancelled(error.getMessage());
        }
        return new ScenarioOutcome.InfrastructureError(error.getClass().getSimpleName() + ": " + error.getMessage());
    }
}
