// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.compatibility;

import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * A scenario's compatibility requirements. A set that contradicts itself is a definition error,
 * rejected here when the scenario is constructed, so it is never a run and never an outcome:
 * a feature required both enabled and disabled, or two accepted ranges of one API that do not
 * overlap.
 */
public record CompatibilityRequirements(List<CompatibilityRequirement> all) {

    public CompatibilityRequirements {
        all = List.copyOf(new LinkedHashSet<>(all));
        rejectContradictions(all);
    }

    public static CompatibilityRequirements none() {
        return new CompatibilityRequirements(List.of());
    }

    public static CompatibilityRequirements of(CompatibilityRequirement... requirements) {
        return new CompatibilityRequirements(List.of(requirements));
    }

    /** These requirements together with {@code other}'s; a contradiction between them is rejected. */
    public CompatibilityRequirements and(CompatibilityRequirements other) {
        List<CompatibilityRequirement> merged = new ArrayList<>(all);
        merged.addAll(other.all);
        return new CompatibilityRequirements(merged);
    }

    public boolean isEmpty() {
        return all.isEmpty();
    }

    public List<CompatibilityRequirement> broker() {
        return all.stream().filter(CompatibilityRequirement::isBrokerRequirement).toList();
    }

    public List<CompatibilityRequirement> client() {
        return all.stream().filter(r -> !r.isBrokerRequirement()).toList();
    }

    public Set<CompatibilityRequirement> brokerSet() {
        return Set.copyOf(broker());
    }

    private static void rejectContradictions(List<CompatibilityRequirement> requirements) {
        Map<FeatureId, FeatureState> features = new HashMap<>();
        Map<KafkaApiKey, List<ApiVersionRange>> apis = new HashMap<>();
        for (CompatibilityRequirement requirement : requirements) {
            if (requirement instanceof CompatibilityRequirement.Feature feature) {
                FeatureState earlier = features.putIfAbsent(feature.feature(), feature.required());
                if (earlier != null && earlier != feature.required()) {
                    throw new IllegalArgumentException("contradictory requirements: feature " + feature.feature()
                            + " is required both " + earlier + " and " + feature.required());
                }
            } else if (requirement instanceof CompatibilityRequirement.ApiVersions api) {
                List<ApiVersionRange> ranges = apis.computeIfAbsent(api.api(), key -> new ArrayList<>());
                for (ApiVersionRange earlier : ranges) {
                    if (!earlier.intersects(api.accepted())) {
                        throw new IllegalArgumentException("contradictory requirements: " + api.api()
                                + " accepts " + earlier + " and also " + api.accepted() + ", which do not overlap");
                    }
                }
                ranges.add(api.accepted());
            }
        }
    }
}
