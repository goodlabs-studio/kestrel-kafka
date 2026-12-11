// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityRegistry;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;

/**
 * The static question a run's target is asked before anything is provisioned: can this backend present the Kafka target and variant
 * the scenario needs (ADR-0007), and does it support every capability, fault and state read the scenario requires (ADR-0014)? A run
 * asks exactly this, in the same order and through the same gates, before it starts a session; a preflight at target depth asks it
 * of the actual backend and stops there, so the two cannot answer differently.
 *
 * <p>It starts no session and opens no cluster. It is the backend's own static answer, never a statement that a started session
 * will honour it: the session's runtime capabilities and its effective compatibility are checked when the run starts, and a run
 * can still end {@code Unsupported} at {@code RUNTIME} or {@code InfrastructureError}. Never qualification.
 */
public final class TargetAdmission {
    private TargetAdmission() {}

    /**
     * @param refusal what a run would end with before provisioning: {@code Invalid} (ambiguous variants), {@code Inapplicable} (the
     *        Kafka target cannot satisfy the scenario) or {@code Unsupported} at {@code PREFLIGHT}
     * @param undeterminable why the question could not be answered (the backend could not be reached, or the attempt was
     *        cancelled): not a refusal of the plan, so a run proceeds and meets the same failure with its own cause
     */
    public record Result(Optional<ScenarioOutcome> refusal, Optional<String> undeterminable) {
        public Result {
            Objects.requireNonNull(refusal, "refusal");
            Objects.requireNonNull(undeterminable, "undeterminable");
        }

        static Result established() { return new Result(Optional.empty(), Optional.empty()); }
        static Result refused(ScenarioOutcome outcome) { return new Result(Optional.of(outcome), Optional.empty()); }
        static Result unknown(String why) { return new Result(Optional.empty(), Optional.of(why)); }
    }

    /** Asks {@code backend} the static question for {@code scenario} (already bound to its target's cluster settings). */
    public static Result check(ClusterBackend backend, CompatibilityRegistry registry, Scenario scenario) {
        Objects.requireNonNull(backend, "backend");
        Objects.requireNonNull(registry, "registry");
        Objects.requireNonNull(scenario, "scenario");
        try {
            CompatibilityGate.Negotiation negotiation = new CompatibilityGate(registry).negotiate(backend, scenario);
            if (negotiation.outcome().isPresent()) {
                return Result.refused(negotiation.outcome().get());
            }
            Scenario resolved = negotiation.scenario().orElseThrow();
            Set<CapabilityRequirement> required = ClusterGate.withDerived(resolved.cluster(), Set.copyOf(resolved.requiredCapabilities()));
            return ClusterGate.preflight(backend, resolved.cluster(), required).map(Result::refused).orElseGet(Result::established);
        } catch (BackendError error) {
            ScenarioOutcome outcome = ClusterGate.failed(error, ClusterGate.Stage.PREFLIGHT);
            if (outcome instanceof ScenarioOutcome.Unsupported unsupported && unsupported.stage() == UnsupportedStage.PREFLIGHT) {
                return Result.refused(outcome);
            }
            return Result.unknown(error.getClass().getSimpleName() + ": " + error.getMessage());
        }
    }
}
