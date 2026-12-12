// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.in;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;

/**
 * The tracked fault lifecycle of one cluster: {@code ClusterHandle.faults()}, the ordinary way to arm a fault (#68, ADR-0014,
 * ADR-0015). It arms fault rules and connection rules for one session and keeps the ledger of what is still armed. It adds no
 * semantics to {@code FaultInjectionPort}: an arm the session cannot honor throws
 * {@code BackendError.CapabilityMissing}.
 *
 * <p>The ledger is what makes a residual check possible without a backend that can list its rules:
 * {@link #armed(Scope)} is every rule that has not been disarmed, and {@link #disarmAll(Scope)} disarms them all. The two
 * families, request rules ({@link FaultRule}, with a {@link FaultHandle}) and connection rules ({@link ConnectionRule}, with a
 * {@link ConnectionRuleHandle}), share one rule-id namespace and are inventoried and disarmed separately by {@link Scope}.
 *
 * <p><b>The ledger knows only what was armed through this lifecycle.</b> The backend cannot list its rules, so a rule armed
 * directly through the raw {@code FaultInjectionPort} (the SPI, {@code ClusterHandle.spi().rawFaults()}) is invisible to
 * {@link #armed(Scope)} and untouched by {@link #disarmAll(Scope)}, and a clean {@link DisarmReport} says nothing about it. A
 * caller that arms through the raw port owns disarming those rules itself.
 */
public interface FaultLifecycle {

    /**
     * Arms {@code rule} and returns its handle once the backend has acknowledged it.
     *
     * <p>An arm that fails after the backend acknowledged it (a refused acknowledgment, a failed
     * subscription) is rolled back with a backend disarm, and the original failure is what is thrown, with
     * the cleanup's failure attached as suppressed. A rule that cannot be disarmed stays in {@link #armed()}
     * and {@link #disarmAll()} as residual: no armed rule is abandoned silently.
     *
     * <p>An arm that <em>throws</em> is an effect-unknown (a transport failure or a timeout does not say
     * whether the backend installed the rule; a mutating call that cannot say is {@code BackendError.Unresolved}).
     * It is handled the same way: the lifecycle disarms by the id the caller supplied. A disarm that returns, or
     * that the backend answers with {@code BackendError.NotFound} (it holds no such rule), is the proof of
     * absence, so the rule is reconciled; a disarm that throws anything else is read conservatively as
     * unreconciled: the id stays in {@link #armed()}, {@link #disarmAll()} is never clean and the id cannot be
     * armed again, until a later disarm returns.
     *
     * @throws IllegalStateException if a handle for the same rule id is still armed through this lifecycle,
     *     before the backend is asked (the shared error taxonomy has no kind for this yet)
     */
    FaultHandle arm(FaultRule rule);

    /**
     * Arms a connection rule (a fault that acts on the next accepted connections, not on a request) and returns its handle once the
     * backend has acknowledged it. The rule id shares the namespace of request rules. The failure semantics of {@link #arm(FaultRule)}
     * apply unchanged: an arm that fails after the acknowledgment is rolled back, an arm that throws is an effect-unknown reconciled by
     * a disarm of the id, and a rule that cannot be disarmed stays in the ledger as residual.
     *
     * @throws IllegalStateException if a rule with the same id (of either family) is still armed through this lifecycle
     * @throws studio.goodlabs.kafka.kestrel.application.port.out.BackendError.CapabilityMissing if the session cannot honour the
     *     rule
     */
    ConnectionRuleHandle arm(ConnectionRule rule);

    /**
     * Waits, for at most {@code bound}, until the hold rule {@code rule} has made a hold and returns the first it made, or is empty when none was
     * observed in that time (a timeout, a lost trace and a released handle say nothing about absence: use
     * {@link FaultHandle#waitFired} for the typed reason). Only a rule armed with {@code HoldRequest} or {@code WithholdResponse}
     * holds.
     *
     * @param rule a handle of this lifecycle
     * @param bound positive
     * @throws IllegalArgumentException if {@code rule} is not a handle of this lifecycle
     * @throws IllegalStateException if the rule is not a hold rule
     */
    Optional<HoldHandle> awaitHeld(FaultHandle rule, Duration bound);

    /** Which family of rules an inventory or a disarm-all covers. */
    enum Scope {
        /** Rules armed with {@link #arm(FaultRule)}. */
        REQUEST_RULES,
        /** Rules armed with {@link #arm(ConnectionRule)}. */
        CONNECTION_RULES,
        /** Both families: a clean report then means nothing armed through this lifecycle is left. */
        ALL
    }

    /** The rules of {@code scope} this lifecycle armed and has not been able to disarm. */
    List<RuleId> armed(Scope scope);

    /** {@link #armed(Scope)} of {@link Scope#ALL}. */
    default List<RuleId> armed() {
        return armed(Scope.ALL);
    }

    /**
     * Disarms every rule of {@code scope} armed through this lifecycle, continuing past failures. What could not be disarmed is reported and stays
     * armed in the ledger, so a repeated call can finish the job; nothing is left silently.
     *
     * <p>Linearizable with {@link #arm}: an arm in flight when disarmAll begins is waited for, for a bounded
     * time, and then disarmed with the rest; one that has not finished by then is reported as residual (and is
     * in {@link #armed()} once it lands). An arm that begins after disarmAll began is not covered by it.
     */
    DisarmReport disarmAll(Scope scope);

    /** {@link #disarmAll(Scope)} of {@link Scope#ALL}: a clean report means nothing armed through this lifecycle is left. */
    default DisarmReport disarmAll() {
        return disarmAll(Scope.ALL);
    }

    /**
     * The result of {@link #disarmAll(Scope)}: {@code residual} maps each rule of the scope armed through this lifecycle that is
     * still armed to why.
     */
    record DisarmReport(List<RuleId> disarmed, Map<RuleId, String> residual) {
        public DisarmReport {
            disarmed = List.copyOf(Objects.requireNonNull(disarmed, "disarmed"));
            residual = Map.copyOf(Objects.requireNonNull(residual, "residual"));
        }

        /** True when no rule of the scope armed through this lifecycle is left armed. Rules armed outside it are not known. */
        public boolean clean() {
            return residual.isEmpty();
        }
    }
}
