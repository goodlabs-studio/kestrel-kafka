package studio.goodlabs.kafka.kestrel.domain.fault;

import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;

/**
 * The capabilities a backend must provide to honor a {@link FaultRule}. Whether a fault can
 * be honored depends on the request phase, the action, and for an error the API and the error
 * code, so a rule needs a qualified capability and not just "supports faults". For example,
 * a backend may answer {@code REQUEST_TIMED_OUT} after applying a Produce but not
 * {@code NOT_LEADER_OR_FOLLOWER}.
 *
 * <p>The ids are exact strings; a backend advertises each one it can honor:
 *
 * <pre>
 *   fault.arming                                          every rule
 *   fault.&lt;phase&gt;.disconnect                              disconnect the connection
 *   fault.&lt;phase&gt;.error.&lt;api&gt;.&lt;error&gt;                  answer with an error for one API
 *   fault.&lt;phase&gt;.mutation.&lt;kind&gt;                       apply a cluster mutation
 * </pre>
 *
 * where {@code <phase>} is the kebab-case {@link RequestPhase}, and {@code <api>} and
 * {@code <error>} are the lower-case kebab names of known ids, or {@code api-N} and
 * {@code code-N} for ids without a name.
 */
public final class FaultCapabilities {

    private FaultCapabilities() {}

    public static Set<CapabilityId> required(FaultRule rule) {
        Set<CapabilityId> required = new LinkedHashSet<>();
        required.add(CoreCapabilities.FAULT_ARMING);
        String phase = kebab(rule.phase().name());
        RuleAction action = rule.action();
        if (action instanceof RuleAction.ReturnError returnError) {
            required.add(id("fault." + phase + ".error." + api(rule.selector().api()) + "." + error(returnError.error())));
        } else if (action instanceof RuleAction.DisconnectConnection) {
            required.add(id("fault." + phase + ".disconnect"));
        } else if (action instanceof RuleAction.ApplyMutation applyMutation) {
            required.add(id("fault." + phase + ".mutation." + applyMutation.mutation().kind()));
            required.addAll(applyMutation.mutation().requiredCapabilities());
        }
        return Set.copyOf(required);
    }

    private static String api(KafkaApiKey key) {
        return key.knownName().map(FaultCapabilities::kebab).orElse("api-" + key.value());
    }

    private static String error(KafkaErrorCode code) {
        return code.knownName().map(FaultCapabilities::kebab).orElse("code-" + code.value());
    }

    private static String kebab(String name) {
        return name.toLowerCase(Locale.ROOT).replace('_', '-');
    }

    private static CapabilityId id(String value) {
        return new CapabilityId(value);
    }
}
