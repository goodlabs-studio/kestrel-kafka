// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioRequirements;

/**
 * What can be said about an {@link ExecutionRequest} without provisioning anything: no backend is launched, no cluster
 * opened and no client created. It is never a token and never proof of execution; {@link Kestrel.ScenarioAccess#start start}
 * repeats every canonical check and trusts nothing a preflight said.
 *
 * <p>Each of the four {@link Part parts} is {@link Status#ESTABLISHED established} (no known refusal), {@link Status#REFUSED
 * refused} (a definite refusal) or {@link Status#UNDETERMINABLE undeterminable} (cannot be decided without provisioning
 * or negotiation, or not evaluated because an earlier part is refused). The parts are judged in order, definition, binding,
 * executor, target, and the first refusal is the one a start would end with.
 *
 * <p>The {@link Depth depth} says how much was asked. {@link Depth#STRUCTURAL} does no I/O and never touches a backend.
 * {@link Depth#TARGET} also asks the ACTUAL backend registry and the backend's own static answer: is the backend registered, does it
 * accept the options, can it present the Kafka target the definition needs, and does it support every capability, fault and state
 * read the definition requires. It may start the backend's sidecar, never opens a cluster, and is still not qualification: the
 * started session's runtime capabilities are checked when a run starts.
 *
 * @param depth what was asked
 * @param requirements the capability requirements of the definition; empty when the definition is refused or native
 * @param requiredRemoteFeatures the features a remote host must offer to run this request (the definition's and the lane's), which
 *        the remote creating call must list; empty when the definition is refused or native
 * @param definitionDigest the canonical {@code definition/v1} digest of a portable definition, as its run reports it
 * @param refusalOutcome the terminal scenario outcome a start would end with when one exists: {@code Invalid},
 *        {@code Unsupported} at {@code PREFLIGHT} or, at target depth, {@code Inapplicable}. Empty when there is no
 *        known terminal outcome — including an established or undeterminable request, and a refused request that
 *        cannot produce a run because starting it throws ({@code executor.unknown}). Prefer {@link #canProceed()} /
 *        {@link #isRefused()} over treating an empty outcome as admission.
 */
public record Preflight(Depth depth, Status status, Check definition, Check binding, Check executor, Check target,
        Optional<ScenarioRequirements> requirements, Set<String> requiredRemoteFeatures, Optional<String> definitionDigest,
        Optional<ScenarioOutcome> refusalOutcome) {

    public enum Status {
        /** No known refusal. It never means the run will pass, that an executor works or that the backend honours the plan. */
        ESTABLISHED,
        /** A definite refusal. */
        REFUSED,
        /** Not decidable without provisioning or negotiation, so not a refusal: a start proceeds and the run may still end
         * {@code Unsupported} at {@code RUNTIME} or {@code Inapplicable}. */
        UNDETERMINABLE
    }

    public enum Part { DEFINITION, BINDING, EXECUTOR, TARGET }

    /** How much a preflight asked. */
    public enum Depth {
        /**
         * Definition, binding and executor only; no I/O, no backend. The target part is
         * {@link Status#UNDETERMINABLE undeterminable} ({@code target.not-asked} or {@code target.negotiated}):
         * structural depth never establishes target support.
         */
        STRUCTURAL,
        /** Also the target: the actual backend registry and the backend's static answer. It may start the backend's sidecar and never opens a cluster. */
        TARGET
    }

    public enum Severity { ERROR, NOTICE }

    /** One finding. {@code code} is a stable machine-readable id; {@code missing} names the capabilities an unsupported
     * plan lacks. */
    public record Diagnostic(Severity severity, String code, String message, Set<CapabilityId> missing) {
        public Diagnostic {
            Objects.requireNonNull(severity, "severity");
            Objects.requireNonNull(code, "code");
            Objects.requireNonNull(message, "message");
            missing = Set.copyOf(missing);
        }
    }

    public record Check(Part part, Status status, List<Diagnostic> diagnostics) {
        public Check {
            Objects.requireNonNull(part, "part");
            Objects.requireNonNull(status, "status");
            diagnostics = List.copyOf(diagnostics);
        }
        static Check established(Part part) { return new Check(part, Status.ESTABLISHED, List.of()); }
    }

    public Preflight {
        Objects.requireNonNull(depth, "depth");
        Objects.requireNonNull(status, "status");
        Objects.requireNonNull(definition, "definition");
        Objects.requireNonNull(binding, "binding");
        Objects.requireNonNull(executor, "executor");
        Objects.requireNonNull(target, "target");
        Objects.requireNonNull(requirements, "requirements");
        requiredRemoteFeatures = java.util.Collections.unmodifiableSortedSet(new java.util.TreeSet<>(requiredRemoteFeatures));
        Objects.requireNonNull(definitionDigest, "definitionDigest");
        Objects.requireNonNull(refusalOutcome, "refusalOutcome");
    }

    /** The four parts in judging order. */
    public List<Check> checks() { return List.of(definition, binding, executor, target); }

    /** Whether the request has a definite refusal ({@link Status#REFUSED}), including configuration misses such as
     * {@code executor.unknown} that never produce a run. */
    public boolean isRefused() { return status == Status.REFUSED; }

    /**
     * Whether starting the request is not known to be refused. True for {@link Status#ESTABLISHED} and
     * {@link Status#UNDETERMINABLE}; false for {@link Status#REFUSED}. It is never proof that the run will pass.
     */
    public boolean canProceed() { return status != Status.REFUSED; }
}
