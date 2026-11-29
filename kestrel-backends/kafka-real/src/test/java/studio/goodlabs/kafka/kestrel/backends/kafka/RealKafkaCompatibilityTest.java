// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityResolution;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ApiVersionRange;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClusterCompatibility;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityEvaluator;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityProfile;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.compatibility.Verdict;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaRelease;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;

/**
 * What the real Kafka backend can say about the Kafka it presents (ADR-0007), without Docker: a promise before anything
 * starts that states only what is known (the release), an effective profile read from the broker itself that states only what
 * the interposer can attribute, and the refusal, never a guess, for everything else.
 */
class RealKafkaCompatibilityTest {

    private static ClusterBackend external(Map<String, String> more) {
        java.util.Map<String, String> options = new java.util.HashMap<>(Map.of(
                "bootstrap", "127.0.0.1:1", "witness-bootstrap", "127.0.0.1:2", "interposer-port", "9"));
        options.putAll(more);
        return new RealKafkaBackendProvider().create(options);
    }

    private static ClusterSpecification oneBroker() {
        return new ClusterSpecification(1, List.of(), KafkaTarget.of(3, 9));
    }

    @Test
    void theProbeStatesTheBrokersRangesCutToWhatTheInterposerCanAttributeAndNothingElse() {
        try (ScriptedBroker broker = new ScriptedBroker()) {
            broker.advertiseUnknownApi();

            Map<KafkaApiKey, ApiVersionRange> ranges = ApiVersionsProbe.read("127.0.0.1:" + broker.port());

            assertThat(ranges.get(KnownKafkaIds.PRODUCE)).as("the broker supports up to 9, the parser up to 11: the intersection")
                    .isEqualTo(new ApiVersionRange(org.apache.kafka.common.protocol.ApiKeys.PRODUCE.oldestVersion(), (short) 9));
            assertThat(ranges).as("an API the broker did not state is not stated").doesNotContainKey(KnownKafkaIds.FETCH);
            assertThat(ranges.keySet()).as("an API no parser knows is left out, not guessed").extracting(KafkaApiKey::value)
                    .doesNotContain((short) 9999);
        }
    }

    @Test
    void aBrokerThatCannotBeAskedStatesNothingRatherThanAnAssumedRange() {
        assertThat(ApiVersionsProbe.read("127.0.0.1:1")).isEmpty();
    }

    @Test
    void theBackendPromisesTheReleaseTheProvisionerStatesAndNothingMore() {
        CompatibilityResolution resolution = external(Map.of("kafka-release", "3.9.0", "broker-id", "4")).resolveCompatibility(oneBroker(), Set.of());

        assertThat(resolution).isInstanceOfSatisfying(CompatibilityResolution.Presents.class, presents -> {
            CompatibilityProfile profile = presents.promised().brokers().get(new BrokerId(4));
            assertThat(profile.release()).isEqualTo(new KafkaRelease(3, 9));
            assertThat(profile.apis()).as("API versions are not known until the broker runs, so they are not promised").isEmpty();
            assertThat(profile.features()).isEmpty();
        });
    }

    @Test
    void aRequirementOnWhatIsNotPromisedIsIndeterminateSoTheScenarioIsRefusedNotRunOnAGuess() {
        CompatibilityResolution.Presents presents = (CompatibilityResolution.Presents)
                external(Map.of("kafka-release", "3.9.0")).resolveCompatibility(oneBroker(), Set.of());
        CompatibilityProfile promised = presents.promised().brokers().get(new BrokerId(0));

        Verdict verdict = CompatibilityEvaluator.evaluateBroker(
                new CompatibilityRequirement.ApiVersions(KnownKafkaIds.PRODUCE, new ApiVersionRange((short) 3, (short) 11)), promised).verdict();

        assertThat(verdict).isEqualTo(Verdict.INDETERMINATE);
    }

    @Test
    void aReleaseThatIsNotKnownOrMoreThanOneBrokerIsNotPresentedAtAll() {
        assertThat(external(Map.of()).resolveCompatibility(oneBroker(), Set.of())).as("no release stated")
                .isInstanceOfSatisfying(CompatibilityResolution.Unsupported.class, u -> assertThat(u.reason()).contains("release"));
        assertThat(external(Map.of("kafka-release", "3.x")).resolveCompatibility(oneBroker(), Set.of())).as("not a release")
                .isInstanceOf(CompatibilityResolution.Unsupported.class);
        assertThat(external(Map.of("kafka-release", "3.9.0")).resolveCompatibility(
                new ClusterSpecification(3, List.of(), KafkaTarget.of(3, 9)), Set.of())).as("three brokers")
                .isInstanceOf(CompatibilityResolution.Unsupported.class);
    }

    @Test
    void anEffectiveProfileKeepsThePromiseOnlyWhenTheReleaseMatchesAndNeverClaimsAnUnstatedFact() {
        CompatibilityProfile promised = CompatibilityProfile.ofRelease(new KafkaRelease(3, 9));
        ClusterCompatibility effective = new ClusterCompatibility(Map.of(new BrokerId(0), new CompatibilityProfile(
                new KafkaRelease(3, 9), Map.of(KnownKafkaIds.PRODUCE, new ApiVersionRange((short) 3, (short) 9)), Map.of())));
        ClusterCompatibility promise = new ClusterCompatibility(Map.of(new BrokerId(0), promised));

        assertThat(effective.deviationsFrom(promise)).as("facts the promise left unknown cannot be broken").isEmpty();
        ClusterCompatibility other = new ClusterCompatibility(Map.of(new BrokerId(0), new CompatibilityProfile(
                new KafkaRelease(3, 8), Map.of(), Map.of())));
        assertThat(other.deviationsFrom(promise)).anyMatch(d -> d.contains("release 3.8 but promised 3.9"));
    }
}
