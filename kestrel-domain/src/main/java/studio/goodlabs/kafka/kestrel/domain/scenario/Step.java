package studio.goodlabs.kafka.kestrel.domain.scenario;

import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import java.util.Objects;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;

/** One step of a scenario. Barriers and composition are added when a scenario needs them. */
public sealed interface Step {

    /** What a backend must provide to execute this step. */
    Set<CapabilityId> requiredCapabilities();

    /**
     * Block until the selected request occurrence has been observed. This awaits an
     * observation; it does not hold the request.
     */
    record WaitFor(RequestSelector selector) implements Step {
        public WaitFor {
            Objects.requireNonNull(selector, "selector");
        }

        @Override
        public Set<CapabilityId> requiredCapabilities() {
            return Set.of(CoreCapabilities.OBSERVATION);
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
}
