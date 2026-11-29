// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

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
        if (requirement instanceof CompatibilityRequirement.ApiVersions api) {
            return evaluateApi(api, cluster);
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

    /**
     * An API requirement is about one version every broker can speak, so it is judged on the common
     * intersection of the brokers' ranges, not broker by broker: brokers supporting 0..1 and 2..3
     * share no version even though each overlaps an accepted 0..3. A broker that does not state a
     * range leaves the answer unknown unless the ranges already known prove it unsatisfied.
     */
    private static RequirementVerdict evaluateApi(CompatibilityRequirement.ApiVersions required, ClusterCompatibility cluster) {
        int min = required.accepted().min();
        int max = required.accepted().max();
        boolean unstated = false;
        for (Map.Entry<BrokerId, CompatibilityProfile> broker : cluster.brokers().entrySet()) {
            Optional<ApiVersionRange> supported = broker.getValue().api(required.api());
            if (supported.isEmpty()) {
                unstated = true;
                continue;
            }
            min = Math.max(min, supported.get().min());
            max = Math.min(max, supported.get().max());
            if (min > max) {
                return new RequirementVerdict(required, Verdict.UNSATISFIED,
                        "no version of " + required.api() + " is supported by every broker within " + required.accepted()
                                + " (conflict at " + broker.getKey() + ", which supports " + supported.get() + ")");
            }
        }
        if (unstated) {
            return new RequirementVerdict(required, Verdict.INDETERMINATE,
                    "not every broker's profile states " + required.api());
        }
        return new RequirementVerdict(required, Verdict.SATISFIED,
                "every broker supports " + required.api() + " versions " + min + ".." + max + " within " + required.accepted());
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
