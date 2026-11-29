// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.in;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;

/**
 * Arms fault rules for one session and keeps the ledger of what is still armed (#68). It adds no
 * semantics to {@code FaultInjectionPort}: an arm the session cannot honor throws
 * {@code BackendError.CapabilityMissing}.
 *
 * <p>The ledger is what makes a residual check possible without a backend that can list its rules:
 * {@link #armed()} is every handle that has not been disarmed, and {@link #disarmAll()} disarms them all.
 *
 * <p><b>The ledger knows only what was armed through this lifecycle.</b> The backend cannot list its rules,
 * so a rule armed directly through {@code FaultInjectionPort} (for example {@code ClusterHandle.faults()}) is
 * invisible to {@link #armed()} and untouched by {@link #disarmAll()}, and a clean {@link DisarmReport} says
 * nothing about it. The supported way to arm a rule that must be tracked and removed is
 * {@link #arm(FaultRule)}; a caller that arms through the raw port owns disarming those rules itself.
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

    /** The rules this lifecycle armed and has not been able to disarm. */
    List<RuleId> armed();

    /**
     * Disarms every rule armed through this lifecycle, continuing past failures. What could not be disarmed is reported and stays
     * armed in the ledger, so a repeated call can finish the job; nothing is left silently.
     *
     * <p>Linearizable with {@link #arm}: an arm in flight when disarmAll begins is waited for, for a bounded
     * time, and then disarmed with the rest; one that has not finished by then is reported as residual (and is
     * in {@link #armed()} once it lands). An arm that begins after disarmAll began is not covered by it.
     */
    DisarmReport disarmAll();

    /**
     * The result of {@link #disarmAll()}: {@code residual} maps each rule armed through this lifecycle that is
     * still armed to why.
     */
    record DisarmReport(List<RuleId> disarmed, Map<RuleId, String> residual) {
        public DisarmReport {
            disarmed = List.copyOf(Objects.requireNonNull(disarmed, "disarmed"));
            residual = Map.copyOf(Objects.requireNonNull(residual, "residual"));
        }

        /** True when no rule armed through this lifecycle is left armed. Rules armed outside it are not known. */
        public boolean clean() {
            return residual.isEmpty();
        }
    }
}
