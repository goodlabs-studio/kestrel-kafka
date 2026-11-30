// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityResolution;
import studio.goodlabs.kafka.kestrel.backends.kafka.RealKafkaBackendProvider;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ApiVersionRange;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClusterCompatibility;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityEvaluator;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityProfile;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.compatibility.Verdict;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaRelease;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;

/**
 * The compatibility a real Apache Kafka 3.9.0 broker presents (ADR-0007, #299): the backend promises the release before it
 * starts anything, and the running session reports what the broker itself states, cut to what the interposer can attribute.
 * The promise holds, and a requirement the promise could not state becomes decidable only on the effective profile. Opt-in
 * ({@code real-kafka}); it fails, never skips, without Docker.
 */
@Tag("real-kafka")
class RealKafkaEffectiveProfileTest {

    private static final ClusterSpecification SPEC =
            new ClusterSpecification(1, List.of(new TopicSpec("compat-topic", 1)), KafkaTarget.of(3, 9));

    @Test
    void theRunningBrokerKeepsThePromiseAndStatesTheApiVersionsThePromiseCouldNot() {
        ClusterBackend backend = new RealKafkaBackendProvider().create(Map.of("provisioner", "managed"));

        CompatibilityResolution resolution = backend.resolveCompatibility(SPEC, Set.of());
        assertThat(resolution).isInstanceOf(CompatibilityResolution.Presents.class);
        ClusterCompatibility promised = ((CompatibilityResolution.Presents) resolution).promised();
        CompatibilityProfile promise = promised.brokers().values().iterator().next();
        assertThat(promise.release()).isEqualTo(new KafkaRelease(3, 9));
        assertThat(promise.apis()).as("nothing about API versions is promised before the broker runs").isEmpty();

        try (ClusterSession session = backend.start(SPEC)) {
            ClusterCompatibility effective = session.effectiveCompatibility().orElseThrow();

            assertThat(effective.deviationsFrom(promised)).as("the session keeps what the backend promised").isEmpty();
            CompatibilityProfile actual = effective.brokers().values().iterator().next();
            assertThat(actual.release()).isEqualTo(new KafkaRelease(3, 9));
            assertThat(actual.apis().get(KnownKafkaIds.PRODUCE))
                    .as("what Apache Kafka 3.9.0 itself states for Produce (0 to 11: it still serves the old versions), cut to what the interposer can read")
                    .isEqualTo(new ApiVersionRange((short) 0, (short) 11));

            CompatibilityRequirement produceNine = new CompatibilityRequirement.ApiVersions(
                    KnownKafkaIds.PRODUCE, new ApiVersionRange((short) 9, (short) 9));
            assertThat(CompatibilityEvaluator.evaluateBroker(produceNine, promise).verdict())
                    .as("not decidable on the promise").isEqualTo(Verdict.INDETERMINATE);
            assertThat(CompatibilityEvaluator.evaluateBroker(produceNine, actual).verdict())
                    .as("decidable, and satisfied, on what the broker reports").isEqualTo(Verdict.SATISFIED);
            assertThat(CompatibilityEvaluator.evaluateBroker(new CompatibilityRequirement.ApiVersions(
                    KnownKafkaIds.PRODUCE, new ApiVersionRange((short) 12, (short) 12)), actual).verdict())
                    .as("a version Kafka 3.9.0 does not state is not claimed").isEqualTo(Verdict.UNSATISFIED);
        }
    }
}
