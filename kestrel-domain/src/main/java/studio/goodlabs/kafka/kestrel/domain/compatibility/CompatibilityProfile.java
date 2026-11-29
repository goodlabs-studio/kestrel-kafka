// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.compatibility;

import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaRelease;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;

/**
 * What one broker presents: its release, the supported version range of each API it lists, and
 * the state of each feature it lists. APIs are keyed by the numeric Kafka API id, so an API the
 * framework has no name for stays representable. Anything not listed is <em>unknown</em>, never
 * assumed unsupported or absent.
 */
public record CompatibilityProfile(
        KafkaRelease release, Map<KafkaApiKey, ApiVersionRange> apis, Map<FeatureId, FeatureStatus> features) {

    public CompatibilityProfile {
        Objects.requireNonNull(release, "release");
        apis = Map.copyOf(apis);
        features = Map.copyOf(features);
    }

    /** A profile that knows only its release. Every API and feature is unknown. */
    public static CompatibilityProfile ofRelease(KafkaRelease release) {
        return new CompatibilityProfile(release, Map.of(), Map.of());
    }

    public Optional<ApiVersionRange> api(KafkaApiKey key) {
        return Optional.ofNullable(apis.get(key));
    }

    /** The feature's status, or an explicit unknown when the profile does not list it. */
    public FeatureStatus feature(FeatureId id) {
        FeatureStatus status = features.get(id);
        return status != null ? status : FeatureStatus.unknown("not stated by this profile");
    }

    /**
     * Where this (effective) profile departs from {@code promised}: a different release, an API
     * range that no longer covers what was promised, or a feature state that differs from a
     * promised known one. An empty list means the promise holds. Facts the promise left unknown
     * cannot be broken.
     */
    public List<String> deviationsFrom(CompatibilityProfile promised) {
        List<String> deviations = new ArrayList<>();
        if (!release.equals(promised.release)) {
            deviations.add("release " + release + " but promised " + promised.release);
        }
        Map<KafkaApiKey, ApiVersionRange> promisedApis = new TreeMap<>((a, b) -> Short.compare(a.value(), b.value()));
        promisedApis.putAll(promised.apis);
        promisedApis.forEach((key, range) -> {
            Optional<ApiVersionRange> actual = api(key);
            if (actual.isEmpty()) {
                deviations.add(key + " not reported but promised " + range);
            } else if (!actual.get().contains(range)) {
                deviations.add(key + " supports " + actual.get() + " but promised " + range);
            }
        });
        promised.features.forEach((id, status) -> {
            if (status.state() == FeatureState.UNKNOWN) {
                return;
            }
            FeatureStatus actual = feature(id);
            if (actual.state() != status.state()) {
                deviations.add("feature " + id + " is " + actual.state() + " but promised " + status.state());
            } else if (status.level().isPresent() && !actual.level().equals(status.level())) {
                deviations.add("feature " + id + " is at level " + actual.level() + " but promised " + status.level());
            }
        });
        return List.copyOf(deviations);
    }
}
