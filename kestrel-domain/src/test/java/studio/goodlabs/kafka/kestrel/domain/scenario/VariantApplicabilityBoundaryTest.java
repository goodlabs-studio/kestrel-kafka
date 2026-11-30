// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ApiVersionRange;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClusterCompatibility;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityEvaluator;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityProfile;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirements;
import studio.goodlabs.kafka.kestrel.domain.compatibility.Verdict;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaRelease;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;

/**
 * Variants of one scenario whose applicability differs by the protocol version a broker speaks (ADR-0007, #299): which
 * variant applies is decided by what the target says, exactly and deterministically, at and around the edge where one stops
 * and the next begins. The variants stand for a scenario whose stimulus is version-dependent but whose asserted invariant is
 * the same; nothing here selects by Kafka release, which ADR-0007 reaches only through facts a broker states (API versions
 * and features), so a variant is never declared applicable to a range of releases it was not shown to fit.
 */
class VariantApplicabilityBoundaryTest {

    private static final KafkaApiKey PRODUCE = KnownKafkaIds.PRODUCE;

    private static Step inject() {
        return new Step.Inject(new FaultRule(new RuleId("r"),
                RequestSelector.of(PRODUCE, "t", 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)),
                RequestPhase.BEFORE_SEND, new RuleAction.WithholdResponse()));
    }

    private static ScenarioVariant producing(String name, int min, int max) {
        return new ScenarioVariant(name,
                CompatibilityRequirements.of(new CompatibilityRequirement.ApiVersions(PRODUCE, new ApiVersionRange((short) min, (short) max))),
                List.of(inject()));
    }

    /** Produce versions 3 to 8, and 9 to 11: the two meet at an edge. */
    private static final ScenarioVariant EARLY = producing("early-produce", 3, 8);
    private static final ScenarioVariant LATE = producing("late-produce", 9, 11);

    private static ClusterCompatibility broker(int min, int max) {
        return new ClusterCompatibility(Map.of(new BrokerId(0), new CompatibilityProfile(
                new KafkaRelease(3, 9), Map.of(PRODUCE, new ApiVersionRange((short) min, (short) max)), Map.of())));
    }

    private static ClusterCompatibility unstated() {
        return new ClusterCompatibility(Map.of(new BrokerId(0), CompatibilityProfile.ofRelease(new KafkaRelease(3, 9))));
    }

    private static VariantSelector.Selection select(ClusterCompatibility cluster) {
        return VariantSelector.select(List.of(candidate(EARLY, cluster), candidate(LATE, cluster)));
    }

    private static VariantSelector.Candidate candidate(ScenarioVariant variant, ClusterCompatibility cluster) {
        Verdict verdict = Verdict.SATISFIED;
        for (CompatibilityRequirement requirement : variant.applicability().all()) {
            Verdict one = CompatibilityEvaluator.evaluate(requirement, cluster, ClientProfile.undeclared()).verdict();
            if (one != Verdict.SATISFIED) {
                verdict = one;
            }
        }
        return new VariantSelector.Candidate(variant, verdict);
    }

    @Test
    void aTargetWhoseRangeEndsBeforeTheEdgeSelectsTheEarlierVariantAlone() {
        assertThat(select(broker(3, 8))).isEqualTo(new VariantSelector.Selection.Selected(EARLY));
    }

    @Test
    void aTargetWhoseRangeStartsAtTheEdgeSelectsTheLaterVariantAlone() {
        assertThat(select(broker(9, 11))).isEqualTo(new VariantSelector.Selection.Selected(LATE));
    }

    @Test
    void aTargetWhoseRangeCoversTheEdgeSatisfiesBothAndIsAmbiguousNeverResolvedByOrder() {
        assertThat(select(broker(3, 9))).isInstanceOfSatisfying(VariantSelector.Selection.Ambiguous.class,
                ambiguous -> assertThat(ambiguous.satisfied()).containsExactly(EARLY, LATE));
        assertThat(select(broker(8, 9))).as("one version either side of the edge").isInstanceOf(VariantSelector.Selection.Ambiguous.class);
    }

    @Test
    void aTargetOutsideEveryVariantAppliesToNoneAndThereIsNoSilentFallback() {
        assertThat(select(broker(12, 13))).isInstanceOf(VariantSelector.Selection.NoneApplies.class);
        assertThat(select(broker(0, 2))).isInstanceOf(VariantSelector.Selection.NoneApplies.class);
    }

    @Test
    void aTargetThatDoesNotStateItsVersionsMakesSelectionUnresolvedNotGuessed() {
        assertThat(select(unstated())).isInstanceOfSatisfying(VariantSelector.Selection.Unresolved.class,
                unresolved -> assertThat(unresolved.indeterminate()).containsExactlyInAnyOrder(EARLY, LATE));
    }

    @Test
    void theSameTargetAlwaysSelectsTheSameVariant() {
        for (int run = 0; run < 50; run++) {
            assertThat(select(broker(3, 8))).isEqualTo(new VariantSelector.Selection.Selected(EARLY));
            assertThat(select(broker(9, 11))).isEqualTo(new VariantSelector.Selection.Selected(LATE));
        }
    }
}
