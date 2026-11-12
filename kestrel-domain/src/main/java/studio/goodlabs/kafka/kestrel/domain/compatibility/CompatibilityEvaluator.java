package studio.goodlabs.kafka.kestrel.domain.compatibility;

import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import java.util.Map;
import java.util.Optional;

/**
 * The pure evaluation of a compatibility requirement against its own source: a broker
 * requirement against a cluster's profiles, a client requirement against the workload's declared
 * client profile. Backend-neutral and free of I/O.
 *
 * <p>Across brokers the answer is the intersection: unsatisfied if any broker fails, otherwise
 * indeterminate if any broker is unknown, otherwise satisfied.
 */
public final class CompatibilityEvaluator {

    private CompatibilityEvaluator() {}

    public static RequirementVerdict evaluate(
            CompatibilityRequirement requirement, ClusterCompatibility cluster, ClientProfile client) {
        if (requirement instanceof CompatibilityRequirement.ClientMode mode) {
            return evaluateClient(mode, client);
        }
        RequirementVerdict result = null;
        for (Map.Entry<BrokerId, CompatibilityProfile> broker : cluster.brokers().entrySet()) {
            RequirementVerdict one = evaluateBroker(requirement, broker.getValue());
            // Keep the worst broker's verdict (satisfied < indeterminate < unsatisfied), so the reason names the cause.
            if (result == null || rank(one.verdict()) > rank(result.verdict())) {
                result = new RequirementVerdict(requirement, one.verdict(), broker.getKey() + ": " + one.reason());
            }
        }
        return result;
    }

    private static int rank(Verdict verdict) {
        return verdict == Verdict.SATISFIED ? 0 : verdict == Verdict.INDETERMINATE ? 1 : 2;
    }

    public static RequirementVerdict evaluateBroker(CompatibilityRequirement requirement, CompatibilityProfile profile) {
        if (requirement instanceof CompatibilityRequirement.ApiVersions api) {
            Optional<ApiVersionRange> supported = profile.api(api.api());
            if (supported.isEmpty()) {
                return new RequirementVerdict(requirement, Verdict.INDETERMINATE, "profile does not state " + api.api());
            }
            boolean ok = supported.get().intersects(api.accepted());
            return new RequirementVerdict(
                    requirement,
                    ok ? Verdict.SATISFIED : Verdict.UNSATISFIED,
                    "supports " + supported.get() + ", scenario accepts " + api.accepted());
        }
        if (requirement instanceof CompatibilityRequirement.Feature feature) {
            return evaluateFeature(feature, profile.feature(feature.feature()));
        }
        throw new IllegalArgumentException("not a broker requirement: " + requirement);
    }

    private static RequirementVerdict evaluateFeature(CompatibilityRequirement.Feature required, FeatureStatus actual) {
        if (actual.state() == FeatureState.UNKNOWN) {
            return new RequirementVerdict(required, Verdict.INDETERMINATE, "unknown: " + actual.basis());
        }
        if (actual.state() != required.required()) {
            return new RequirementVerdict(
                    required, Verdict.UNSATISFIED, "is " + actual.state() + " (" + actual.basis() + ")");
        }
        if (required.minLevel().isPresent()) {
            if (actual.level().isEmpty()) {
                return new RequirementVerdict(required, Verdict.INDETERMINATE, "level not stated (" + actual.basis() + ")");
            }
            if (actual.level().getAsInt() < required.minLevel().getAsInt()) {
                return new RequirementVerdict(
                        required,
                        Verdict.UNSATISFIED,
                        "level " + actual.level().getAsInt() + " is below " + required.minLevel().getAsInt());
            }
        }
        return new RequirementVerdict(required, Verdict.SATISFIED, actual.basis());
    }

    private static RequirementVerdict evaluateClient(CompatibilityRequirement.ClientMode required, ClientProfile client) {
        if (!client.declared()) {
            return new RequirementVerdict(required, Verdict.INDETERMINATE, "the workload declared no client profile");
        }
        boolean selected = client.selectedModes().contains(required.mode());
        return new RequirementVerdict(
                required,
                selected ? Verdict.SATISFIED : Verdict.UNSATISFIED,
                selected ? client.library() + " selects it" : client.library() + " does not select it");
    }
}
