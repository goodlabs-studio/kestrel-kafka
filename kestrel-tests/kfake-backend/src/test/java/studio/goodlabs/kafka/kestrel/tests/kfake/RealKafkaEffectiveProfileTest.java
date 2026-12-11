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
import studio.goodlabs.kafka.kestrel.conformance.RealKafkaFixture;

/**
 * The compatibility a real Apache Kafka 3.9.2 broker presents (ADR-0007, #299): the backend promises the release before it
 * starts anything, and the running session reports what the broker itself states, cut to what the interposer can attribute.
 * The promise holds, and a requirement the promise could not state becomes decidable only on the effective profile. Opt-in
 * ({@code real-kafka}); it fails, never skips, without Docker.
 */
@Tag("real-kafka")
class RealKafkaEffectiveProfileTest {

    private static final ClusterSpecification SPEC =
            new ClusterSpecification(1, List.of(new TopicSpec("compat-topic", 1)), KafkaTarget.of(RealKafkaFixture.MAJOR, RealKafkaFixture.MINOR));

    @Test
    void theRunningBrokerKeepsThePromiseAndStatesTheApiVersionsThePromiseCouldNot() {
        ClusterBackend backend = new RealKafkaBackendProvider().create(RealKafkaFixture.managedOptions(Map.of()));

        CompatibilityResolution resolution = backend.resolveCompatibility(SPEC, Set.of());
        assertThat(resolution).isInstanceOf(CompatibilityResolution.Presents.class);
        ClusterCompatibility promised = ((CompatibilityResolution.Presents) resolution).promised();
        CompatibilityProfile promise = promised.brokers().values().iterator().next();
        assertThat(promise.release()).isEqualTo(new KafkaRelease(RealKafkaFixture.MAJOR, RealKafkaFixture.MINOR));
        assertThat(promise.apis()).as("nothing about API versions is promised before the broker runs").isEmpty();

        try (ClusterSession session = backend.start(SPEC)) {
            ClusterCompatibility effective = session.effectiveCompatibility().orElseThrow();

            assertThat(effective.deviationsFrom(promised)).as("the session keeps what the backend promised").isEmpty();
            CompatibilityProfile actual = effective.brokers().values().iterator().next();
            assertThat(actual.release()).isEqualTo(new KafkaRelease(RealKafkaFixture.MAJOR, RealKafkaFixture.MINOR));
            // What the broker states (its release's own Produce range), cut to what the interposer reads with the kafka-clients on
            // the classpath: 3.x reads Produce from version 0, 4.x from version 3 (KIP-896 removed 0 to 2). Both follow the run.
            short[] stated = RealKafkaFixture.brokerProduceVersions();
            short readableFrom = (short) Math.max(stated[0], org.apache.kafka.common.protocol.ApiKeys.PRODUCE.oldestVersion());
            short readableTo = (short) Math.min(stated[1], org.apache.kafka.common.protocol.ApiKeys.PRODUCE.latestVersion());
            assertThat(actual.apis().get(KnownKafkaIds.PRODUCE))
                    .as("what Apache Kafka %s itself states for Produce (%d to %d), cut to what the interposer can read",
                            RealKafkaFixture.RELEASE, stated[0], stated[1])
                    .isEqualTo(new ApiVersionRange(readableFrom, readableTo));

            CompatibilityRequirement produceNine = new CompatibilityRequirement.ApiVersions(
                    KnownKafkaIds.PRODUCE, new ApiVersionRange((short) 9, (short) 9));
            assertThat(CompatibilityEvaluator.evaluateBroker(produceNine, promise).verdict())
                    .as("not decidable on the promise").isEqualTo(Verdict.INDETERMINATE);
            assertThat(CompatibilityEvaluator.evaluateBroker(produceNine, actual).verdict())
                    .as("decidable, and satisfied, on what the broker reports").isEqualTo(Verdict.SATISFIED);
            assertThat(CompatibilityEvaluator.evaluateBroker(new CompatibilityRequirement.ApiVersions(
                    KnownKafkaIds.PRODUCE, new ApiVersionRange((short) (stated[1] + 1), (short) (stated[1] + 1))), actual).verdict())
                    .as("a version Kafka %s does not state is not claimed", RealKafkaFixture.RELEASE).isEqualTo(Verdict.UNSATISFIED);
        }
    }
}
