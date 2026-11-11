package studio.goodlabs.kafka.kestrel.domain.scenario;

import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import java.util.Objects;

/** One step of a scenario. Barriers and composition are added when a scenario needs them. */
public sealed interface Step {

    /** Block until the selected request occurrence has been observed. */
    record WaitFor(RequestSelector selector) implements Step {
        public WaitFor {
            Objects.requireNonNull(selector, "selector");
        }
    }

    /** Arm a fault rule. The rule is installed and acknowledged before the step completes. */
    record Inject(FaultRule rule) implements Step {
        public Inject {
            Objects.requireNonNull(rule, "rule");
        }
    }

    /** Apply a cluster mutation directly, not triggered by a request. */
    record Mutate(ClusterMutation mutation) implements Step {
        public Mutate {
            Objects.requireNonNull(mutation, "mutation");
        }
    }
}
