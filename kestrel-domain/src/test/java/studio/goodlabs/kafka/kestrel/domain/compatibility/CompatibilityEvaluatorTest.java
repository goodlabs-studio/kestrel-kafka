// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.compatibility;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaRelease;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class CompatibilityEvaluatorTest {

    private static final FeatureId FEATURE = KnownCompatibilityIds.CONSUMER_GROUP_PROTOCOL;
    private static final KafkaRelease RELEASE = new KafkaRelease(4, 0);

    private static CompatibilityProfile withFeature(FeatureStatus status) {
        return new CompatibilityProfile(RELEASE, Map.of(), Map.of(FEATURE, status));
    }

    private static Verdict verdict(CompatibilityRequirement requirement, CompatibilityProfile profile) {
        return CompatibilityEvaluator.evaluateBroker(requirement, profile).verdict();
    }

    @Test
    void anEnabledFeatureSatisfiesAnEnabledRequirement() {
        assertThat(verdict(CompatibilityRequirement.Feature.enabled(FEATURE), withFeature(FeatureStatus.enabled("x"))))
                .isEqualTo(Verdict.SATISFIED);
    }

    @Test
    void anAbsentOrDisabledFeatureDoesNotSatisfyAnEnabledRequirement() {
        CompatibilityRequirement required = CompatibilityRequirement.Feature.enabled(FEATURE);

        assertThat(verdict(required, withFeature(FeatureStatus.absent("x")))).isEqualTo(Verdict.UNSATISFIED);
        assertThat(verdict(required, withFeature(FeatureStatus.disabled("x")))).isEqualTo(Verdict.UNSATISFIED);
    }

    @Test
    void anUnknownFeatureIsIndeterminateAndNeverSatisfied() {
        CompatibilityRequirement required = CompatibilityRequirement.Feature.enabled(FEATURE);

        assertThat(verdict(required, withFeature(FeatureStatus.unknown("x")))).isEqualTo(Verdict.INDETERMINATE);
        // A feature the profile does not list at all is just as unknown.
        assertThat(verdict(required, CompatibilityProfile.ofRelease(RELEASE))).isEqualTo(Verdict.INDETERMINATE);
    }

    @Test
    void aRequirementThatAFeatureBeDisabledOrAbsentIsAlsoExact() {
        assertThat(verdict(CompatibilityRequirement.Feature.disabled(FEATURE), withFeature(FeatureStatus.disabled("x"))))
                .isEqualTo(Verdict.SATISFIED);
        assertThat(verdict(CompatibilityRequirement.Feature.disabled(FEATURE), withFeature(FeatureStatus.enabled("x"))))
                .isEqualTo(Verdict.UNSATISFIED);
        assertThat(verdict(CompatibilityRequirement.Feature.absent(FEATURE), withFeature(FeatureStatus.absent("x"))))
                .isEqualTo(Verdict.SATISFIED);
    }

    @Test
    void aFeatureLevelRequirementComparesLevels() {
        CompatibilityRequirement atLeast2 = CompatibilityRequirement.Feature.enabledAtLevel(FEATURE, 2);

        assertThat(verdict(atLeast2, withFeature(FeatureStatus.enabledAtLevel(2, "x")))).isEqualTo(Verdict.SATISFIED);
        assertThat(verdict(atLeast2, withFeature(FeatureStatus.enabledAtLevel(1, "x")))).isEqualTo(Verdict.UNSATISFIED);
        assertThat(verdict(atLeast2, withFeature(FeatureStatus.enabled("level not stated"))))
                .isEqualTo(Verdict.INDETERMINATE);
    }

    @Test
    void anApiRangeRequirementIsSatisfiedByIntersection() {
        KafkaApiKey api = KafkaApiKey.of(8);
        CompatibilityProfile profile = new CompatibilityProfile(RELEASE, Map.of(api, ApiVersionRange.of(3, 9)), Map.of());

        assertThat(verdict(new CompatibilityRequirement.ApiVersions(api, ApiVersionRange.of(7, 12)), profile))
                .isEqualTo(Verdict.SATISFIED); // overlaps, though the broker does not support all of 7..12
        assertThat(verdict(new CompatibilityRequirement.ApiVersions(api, ApiVersionRange.of(10, 12)), profile))
                .isEqualTo(Verdict.UNSATISFIED);
        assertThat(verdict(new CompatibilityRequirement.ApiVersions(KafkaApiKey.of(9), ApiVersionRange.of(0, 1)), profile))
                .isEqualTo(Verdict.INDETERMINATE); // not listed, so unknown rather than unsupported
    }

    @Test
    void anApiIdTheFrameworkHasNoNameForIsRepresentableInAProfileAndARequirement() {
        KafkaApiKey future = KafkaApiKey.of(9_999);
        CompatibilityProfile profile = new CompatibilityProfile(RELEASE, Map.of(future, ApiVersionRange.of(0, 2)), Map.of());
        CompatibilityRequirement requirement = new CompatibilityRequirement.ApiVersions(future, ApiVersionRange.of(1, 1));

        assertThat(future.knownName()).isEmpty();
        assertThat(profile.api(future)).contains(ApiVersionRange.of(0, 2));
        assertThat(verdict(requirement, profile)).isEqualTo(Verdict.SATISFIED);
    }

    @Test
    void acrossBrokersARequirementHoldsOnlyIfItHoldsOnEveryBroker() {
        CompatibilityRequirement required = CompatibilityRequirement.Feature.enabled(FEATURE);
        CompatibilityProfile on = withFeature(FeatureStatus.enabled("x"));
        CompatibilityProfile off = withFeature(FeatureStatus.disabled("x"));
        CompatibilityProfile unknown = withFeature(FeatureStatus.unknown("x"));

        ClusterCompatibility mixed = new ClusterCompatibility(Map.of(new BrokerId(0), on, new BrokerId(1), off));
        ClusterCompatibility unsure = new ClusterCompatibility(Map.of(new BrokerId(0), on, new BrokerId(1), unknown));

        assertThat(CompatibilityEvaluator.evaluate(required, ClusterCompatibility.uniform(3, on), ClientProfile.undeclared())
                        .verdict())
                .isEqualTo(Verdict.SATISFIED);
        RequirementVerdict failing = CompatibilityEvaluator.evaluate(required, mixed, ClientProfile.undeclared());
        assertThat(failing.verdict()).isEqualTo(Verdict.UNSATISFIED);
        assertThat(failing.reason()).contains("broker-1");
        assertThat(CompatibilityEvaluator.evaluate(required, unsure, ClientProfile.undeclared()).verdict())
                .isEqualTo(Verdict.INDETERMINATE);
    }

    @Test
    void aClientRequirementIsEvaluatedAgainstTheWorkloadsProfileNotTheBrokers() {
        CompatibilityRequirement required =
                new CompatibilityRequirement.ClientMode(KnownCompatibilityIds.CONSUMER_GROUP_PROTOCOL_CLIENT);
        ClusterCompatibility cluster = ClusterCompatibility.uniform(1, withFeature(FeatureStatus.enabled("x")));

        ClientProfile selects =
                ClientProfile.declared("a new client", Set.of(KnownCompatibilityIds.CONSUMER_GROUP_PROTOCOL_CLIENT));
        ClientProfile doesNot = ClientProfile.declared("an old client", Set.of());

        assertThat(CompatibilityEvaluator.evaluate(required, cluster, selects).verdict()).isEqualTo(Verdict.SATISFIED);
        assertThat(CompatibilityEvaluator.evaluate(required, cluster, doesNot).verdict()).isEqualTo(Verdict.UNSATISFIED);
        assertThat(CompatibilityEvaluator.evaluate(required, cluster, ClientProfile.undeclared()).verdict())
                .isEqualTo(Verdict.INDETERMINATE);
    }

    @Test
    void conjunctionNeverTurnsUnknownIntoSatisfied() {
        assertThat(Verdict.SATISFIED.and(Verdict.INDETERMINATE)).isEqualTo(Verdict.INDETERMINATE);
        assertThat(Verdict.INDETERMINATE.and(Verdict.UNSATISFIED)).isEqualTo(Verdict.UNSATISFIED);
        assertThat(Verdict.SATISFIED.and(Verdict.SATISFIED)).isEqualTo(Verdict.SATISFIED);
    }

    @Test
    void conflictingRequirementsAreRejectedWhenTheSetIsConstructed() {
        assertThatThrownBy(() -> CompatibilityRequirements.of(
                        CompatibilityRequirement.Feature.enabled(FEATURE), CompatibilityRequirement.Feature.disabled(FEATURE)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("contradictory");

        KafkaApiKey api = KafkaApiKey.of(8);
        assertThatThrownBy(() -> CompatibilityRequirements.of(
                        new CompatibilityRequirement.ApiVersions(api, ApiVersionRange.of(0, 2)),
                        new CompatibilityRequirement.ApiVersions(api, ApiVersionRange.of(5, 6))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("do not overlap");
    }

    @Test
    void requirementsThatAgreeOrOverlapAreAccepted() {
        KafkaApiKey api = KafkaApiKey.of(8);

        CompatibilityRequirements ok = CompatibilityRequirements.of(
                CompatibilityRequirement.Feature.enabled(FEATURE),
                CompatibilityRequirement.Feature.enabled(FEATURE),
                new CompatibilityRequirement.ApiVersions(api, ApiVersionRange.of(0, 5)),
                new CompatibilityRequirement.ApiVersions(api, ApiVersionRange.of(3, 8)));

        assertThat(ok.all()).hasSize(3); // the duplicate is collapsed
    }

    @Test
    void aProfileDeviatesFromAPromiseOnlyWhereTheRelevantFactChanged() {
        KafkaApiKey api = KafkaApiKey.of(8);
        CompatibilityProfile promised = new CompatibilityProfile(
                RELEASE,
                Map.of(api, ApiVersionRange.of(2, 6)),
                Map.of(FEATURE, FeatureStatus.enabled("p"), new FeatureId("other"), FeatureStatus.unknown("p")));

        CompatibilityProfile same = new CompatibilityProfile(
                RELEASE,
                Map.of(api, ApiVersionRange.of(0, 9)), // wider than promised is fine
                Map.of(FEATURE, FeatureStatus.enabled("a")));
        CompatibilityProfile narrower = new CompatibilityProfile(
                RELEASE, Map.of(api, ApiVersionRange.of(2, 4)), Map.of(FEATURE, FeatureStatus.enabled("a")));
        CompatibilityProfile flipped = new CompatibilityProfile(
                new KafkaRelease(3, 9), Map.of(api, ApiVersionRange.of(2, 6)), Map.of(FEATURE, FeatureStatus.disabled("a")));

        assertThat(same.deviationsFrom(promised)).isEmpty(); // an unknown promised fact cannot be broken
        assertThat(narrower.deviationsFrom(promised)).singleElement().asString().contains("supports 2..4");
        assertThat(flipped.deviationsFrom(promised)).hasSize(2);
    }

    private static ClusterCompatibility clusterOf(CompatibilityProfile... profiles) {
        Map<BrokerId, CompatibilityProfile> map = new java.util.LinkedHashMap<>();
        for (int i = 0; i < profiles.length; i++) {
            map.put(new BrokerId(i), profiles[i]);
        }
        return new ClusterCompatibility(map);
    }

    private static CompatibilityProfile supporting(int min, int max) {
        return new CompatibilityProfile(RELEASE, Map.of(KafkaApiKey.of(1), ApiVersionRange.of(min, max)), Map.of());
    }

    private static Verdict clusterVerdict(int accMin, int accMax, ClusterCompatibility cluster) {
        return CompatibilityEvaluator.evaluate(
                        new CompatibilityRequirement.ApiVersions(KafkaApiKey.of(1), ApiVersionRange.of(accMin, accMax)),
                        cluster,
                        ClientProfile.undeclared())
                .verdict();
    }

    @Test
    void brokersWithDisjointApiRangesShareNoVersionEvenWhenEachOverlapsTheAcceptedRange() {
        assertThat(clusterVerdict(0, 3, clusterOf(supporting(0, 1), supporting(2, 3)))).isEqualTo(Verdict.UNSATISFIED);
    }

    @Test
    void aSharedVersionInsideTheAcceptedRangeSatisfiesAndOneOutsideDoesNot() {
        assertThat(clusterVerdict(0, 3, clusterOf(supporting(0, 2), supporting(2, 3)))).isEqualTo(Verdict.SATISFIED);
        assertThat(clusterVerdict(3, 5, clusterOf(supporting(0, 2), supporting(2, 5)))).isEqualTo(Verdict.UNSATISFIED);
    }

    @Test
    void aBrokerThatStatesNoRangeIsIndeterminateUnlessKnownRangesAlreadyConflict() {
        CompatibilityProfile unstated = CompatibilityProfile.ofRelease(RELEASE);

        assertThat(clusterVerdict(0, 3, clusterOf(supporting(0, 3), unstated))).isEqualTo(Verdict.INDETERMINATE);
        assertThat(clusterVerdict(0, 3, clusterOf(supporting(0, 1), supporting(2, 3), unstated)))
                .isEqualTo(Verdict.UNSATISFIED);
    }

    @Test
    void anEffectiveClusterWithAnExtraOrMissingBrokerDeviatesFromThePromise() {
        ClusterCompatibility one = clusterOf(supporting(0, 1));
        ClusterCompatibility two = clusterOf(supporting(0, 1), supporting(0, 1));

        assertThat(two.deviationsFrom(one)).hasSize(1).first().asString().contains("not promised");
        assertThat(one.deviationsFrom(two)).hasSize(1).first().asString().contains("not reported");
        assertThat(one.deviationsFrom(one)).isEmpty();
    }

    @Test
    void aNegativeFeatureLevelIsRejected() {
        assertThatThrownBy(() -> CompatibilityRequirement.Feature.enabledAtLevel(FEATURE, -1))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
