package studio.goodlabs.kafka.kestrel.application.port.out;

import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import java.util.Objects;

/** Proof that the backend has installed a rule and will apply it to matching requests from now on. */
public record ArmedRule(RuleId id) {

    public ArmedRule {
        Objects.requireNonNull(id, "id");
    }
}
