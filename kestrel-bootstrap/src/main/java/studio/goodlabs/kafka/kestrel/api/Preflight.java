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
 * @param requirements the capability requirements of the definition; empty when the definition is refused or native
 * @param definitionDigest the canonical {@code definition/v1} digest of a portable definition, as its run reports it
 * @param refusal the outcome a start would end with: {@code Invalid}, or {@code Unsupported} at {@code PREFLIGHT}. Empty
 *        for an established or undeterminable request, and for a refused one that no run can come from because starting it
 *        throws ({@code executor.unknown})
 */
public record Preflight(Status status, Check definition, Check binding, Check executor, Check target,
        Optional<ScenarioRequirements> requirements, Optional<String> definitionDigest, Optional<ScenarioOutcome> refusal) {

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
        Objects.requireNonNull(status, "status");
        Objects.requireNonNull(definition, "definition");
        Objects.requireNonNull(binding, "binding");
        Objects.requireNonNull(executor, "executor");
        Objects.requireNonNull(target, "target");
        Objects.requireNonNull(requirements, "requirements");
        Objects.requireNonNull(definitionDigest, "definitionDigest");
        Objects.requireNonNull(refusal, "refusal");
    }

    /** The four parts in judging order. */
    public List<Check> checks() { return List.of(definition, binding, executor, target); }
}
