// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.compatibility;

import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Per-broker compatibility profiles. The first implementation presents the same profile on every
 * broker ({@link #uniform}), but the model is keyed by broker from the start, so a mixed-version
 * cluster is profiles that differ rather than a redesign.
 *
 * <p>A cluster-wide answer is the intersection across brokers: a requirement holds only if it
 * holds on every broker, fails if it fails on any, and is unknown otherwise.
 */
public record ClusterCompatibility(Map<BrokerId, CompatibilityProfile> brokers) {

    public ClusterCompatibility {
        if (brokers.isEmpty()) {
            throw new IllegalArgumentException("a cluster has at least one broker");
        }
        brokers = Map.copyOf(brokers);
    }

    public static ClusterCompatibility uniform(int brokerCount, CompatibilityProfile profile) {
        if (brokerCount < 1) {
            throw new IllegalArgumentException("a cluster needs at least one broker: " + brokerCount);
        }
        Map<BrokerId, CompatibilityProfile> map = new LinkedHashMap<>();
        for (int i = 0; i < brokerCount; i++) {
            map.put(new BrokerId(i), profile);
        }
        return new ClusterCompatibility(map);
    }

    /** Deviations of this effective cluster from the promised one, per broker. */
    public List<String> deviationsFrom(ClusterCompatibility promised) {
        List<String> deviations = new ArrayList<>();
        promised.brokers.forEach((id, promisedProfile) -> {
            CompatibilityProfile actual = brokers.get(id);
            if (actual == null) {
                deviations.add(id + " is not reported but was promised");
                return;
            }
            for (String deviation : actual.deviationsFrom(promisedProfile)) {
                deviations.add(id + ": " + deviation);
            }
        });
        brokers.keySet().stream()
                .filter(id -> !promised.brokers.containsKey(id))
                .sorted((a, b) -> Integer.compare(a.value(), b.value()))
                .forEach(id -> deviations.add(id + " is reported but was not promised"));
        return List.copyOf(deviations);
    }
}
