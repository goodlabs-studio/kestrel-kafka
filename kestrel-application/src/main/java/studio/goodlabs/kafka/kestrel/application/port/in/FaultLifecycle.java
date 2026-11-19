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
 * {@link #armed()} is every handle that has not been disarmed, and {@link #reset()} disarms them all.
 */
public interface FaultLifecycle {

    /**
     * Arms {@code rule} and returns its handle once the backend has acknowledged it.
     *
     * @throws IllegalStateException if a handle for the same rule id is still armed, before the backend is asked
     */
    FaultHandle arm(FaultRule rule);

    /** The rules this lifecycle armed and has not been able to disarm. */
    List<RuleId> armed();

    /**
     * Disarms every armed rule, continuing past failures. What could not be disarmed is reported and stays
     * armed in the ledger, so a repeated call can finish the job; nothing is left silently.
     */
    Reset reset();

    /** The result of {@link #reset()}: {@code residual} maps each rule that is still armed to why. */
    record Reset(List<RuleId> disarmed, Map<RuleId, String> residual) {
        public Reset {
            disarmed = List.copyOf(Objects.requireNonNull(disarmed, "disarmed"));
            residual = Map.copyOf(Objects.requireNonNull(residual, "residual"));
        }

        /** True when nothing is left armed. */
        public boolean clean() {
            return residual.isEmpty();
        }
    }
}
