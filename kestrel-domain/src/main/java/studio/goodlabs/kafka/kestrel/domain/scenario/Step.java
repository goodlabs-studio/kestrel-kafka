package studio.goodlabs.kafka.kestrel.domain.scenario;

import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import java.util.Objects;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;

/** One step of a scenario. Barriers and composition are added when a scenario needs them. */
public sealed interface Step {

    /** What a backend must provide to execute this step. */
    Set<CapabilityId> requiredCapabilities();

    /**
     * Block until the selected request occurrence has been observed. This awaits an
     * observation; it does not hold the request.
     *
     * <p>It is realized by arming a backend-side observation-only rule ({@code RuleAction.Observe})
     * and waiting for that rule's {@code RuleMatched} event, subscribed from the cursor
     * {@code arm} returned so the match cannot be missed. The engine does not count occurrences
     * itself (ADR-0006), so it needs arming, replayable observation, and the three event types involved: a
     * {@code RuleMatched} is always caused by a {@code RequestObserved}, so a backend cannot
     * honestly offer the one without the other.
     */
    record WaitFor(RequestSelector selector) implements Step {
        public WaitFor {
            Objects.requireNonNull(selector, "selector");
        }

        @Override
        public Set<CapabilityId> requiredCapabilities() {
            return Set.of(
                    CoreCapabilities.FAULT_ARMING,
                    new CapabilityId("fault.observe.api-" + selector.api().value()),
                    CoreCapabilities.OBSERVATION,
                    ObservationCapabilities.RULE_ARMED,
                    ObservationCapabilities.REQUEST_OBSERVED,
                    ObservationCapabilities.RULE_MATCHED);
        }
    }

    /** Arm a fault rule. The rule is installed and acknowledged before the step completes. */
    record Inject(FaultRule rule) implements Step {
        public Inject {
            Objects.requireNonNull(rule, "rule");
        }

        @Override
        public Set<CapabilityId> requiredCapabilities() {
            return rule.requiredCapabilities();
        }
    }

    /**
     * Release what the hold rule {@code rule} (armed by an earlier {@link Inject} with {@code HoldRequest} or
     * {@code WithholdResponse}) holds. The step first waits, bounded by the scenario's deadline, until the rule's
     * {@code FaultApplied} has been observed (the hold is established), then releases it on signal. A release is a
     * mutation of the cluster, so the run does not continue past one whose effect is unknown. Releasing a hold that
     * was already discarded (the connection was lost) returns the discard and is not an error: the trace and the
     * assertions say what happened.
     */
    record ReleaseHold(RuleId rule) implements Step {
        public ReleaseHold {
            Objects.requireNonNull(rule, "rule");
        }

        @Override
        public Set<CapabilityId> requiredCapabilities() {
            // Waiting for the hold to be established reads the trace; the hold cell itself is required by the Inject.
            return Set.of(
                    CoreCapabilities.FAULT_ARMING,
                    CoreCapabilities.OBSERVATION,
                    ObservationCapabilities.REQUEST_OBSERVED,
                    ObservationCapabilities.FAULT_APPLIED);
        }
    }

    /** Apply a cluster mutation directly, not triggered by a request. */
    record Mutate(ClusterMutation mutation) implements Step {
        public Mutate {
            Objects.requireNonNull(mutation, "mutation");
        }

        @Override
        public Set<CapabilityId> requiredCapabilities() {
            return mutation.requiredCapabilities();
        }
    }

    /** When a {@link Witness} step reads state. */
    enum WitnessTiming {
        /** In the order of the steps, where it is written: the workload may still be running. */
        WHEN_REACHED,
        /**
         * After the workload has finished and before the session closes: the state at the end of the run, which
         * is what an assertion about the outcome of the workload needs.
         */
        AFTER_WORKLOAD
    }

    /**
     * Take one state witness while the session is open (ADR-0012, amended by #133) and keep it in the run as
     * evidence under {@code name}. An assertion reads the record only after the trace is complete, and it says
     * what the state was when the witness was taken, "as of its frontier" only if the backend supplied one. The
     * session is never read after it has closed.
     */
    record Witness(String name, StateRequest request, WitnessTiming timing) implements Step {
        public Witness {
            Objects.requireNonNull(name, "name");
            if (name.isBlank()) {
                throw new IllegalArgumentException("a witness step needs a name");
            }
            Objects.requireNonNull(request, "request");
            Objects.requireNonNull(timing, "timing");
        }

        @Override
        public Set<CapabilityId> requiredCapabilities() {
            return request.requiredCapabilities();
        }
    }
}
