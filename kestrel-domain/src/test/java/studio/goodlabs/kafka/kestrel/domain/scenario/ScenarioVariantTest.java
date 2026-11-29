// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ApiVersionRange;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirements;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KnownCompatibilityIds;
import studio.goodlabs.kafka.kestrel.domain.compatibility.RuntimePremise;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ScenarioCompatibility;
import studio.goodlabs.kafka.kestrel.domain.compatibility.Verdict;
import studio.goodlabs.kafka.kestrel.domain.event.EventId;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;

class ScenarioVariantTest {

    private static final KafkaApiKey HEARTBEAT = KafkaApiKey.of(68);
    private static final KafkaApiKey JOIN_GROUP = KafkaApiKey.of(11);

    private static Step injectOn(KafkaApiKey api) {
        return new Step.Inject(new FaultRule(
                new RuleId("fault-" + api.value()),
                RequestSelector.of(api, "orders", 0, new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)),
                RequestPhase.BEFORE_APPLY,
                new RuleAction.ReturnError(KnownKafkaIds.REQUEST_TIMED_OUT)));
    }

    private static final ScenarioVariant CONSUMER = new ScenarioVariant(
            "consumer-protocol",
            CompatibilityRequirements.of(CompatibilityRequirement.Feature.enabled(KnownCompatibilityIds.CONSUMER_GROUP_PROTOCOL)),
            List.of(injectOn(HEARTBEAT)));
    private static final ScenarioVariant CLASSIC = new ScenarioVariant(
            "classic-protocol", CompatibilityRequirements.none(), List.of(injectOn(JOIN_GROUP)));

    private static Scenario scenario(List<Step> sharedSteps, ScenarioCompatibility compatibility, ScenarioVariant... variants) {
        return new Scenario(
                "coordinator-failure",
                new ClusterSpecification(3, List.of(new TopicSpec("orders", 1)), KafkaTarget.of(4, 0)),
                Set.of(),
                sharedSteps,
                List.of(),
                Duration.ofSeconds(30),
                compatibility,
                List.of(variants));
    }

    private static Set<String> ids(Set<CapabilityRequirement> required) {
        return required.stream().map(r -> r.id().value()).collect(java.util.stream.Collectors.toSet());
    }

    private static ScenarioEvent.RequestObserved observed(KafkaApiKey api, int version) {
        return new ScenarioEvent.RequestObserved(
                new EventId("e"), 1, Instant.EPOCH, new RequestId("r"), api, (short) version, 0, List.of(), false, Optional.empty());
    }

    @Test
    void capabilitiesAreDerivedOnlyFromTheSelectedVariant() {
        Scenario scenario = scenario(List.of(), ScenarioCompatibility.none(), CONSUMER, CLASSIC);

        assertThat(ids(scenario.resolve(CONSUMER).requiredCapabilities()))
                .anyMatch(id -> id.contains("api-68"))
                .noneMatch(id -> id.contains("api-11"));
        assertThat(ids(scenario.resolve(CLASSIC).requiredCapabilities()))
                .anyMatch(id -> id.contains("api-11"))
                .noneMatch(id -> id.contains("api-68"));
    }

    @Test
    void capabilitiesCannotBeAskedOfAScenarioWhoseVariantIsNotYetSelected() {
        Scenario scenario = scenario(List.of(), ScenarioCompatibility.none(), CONSUMER, CLASSIC);

        assertThatThrownBy(scenario::requiredCapabilities).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(scenario::derivedRequirements).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void aResolvedScenarioCarriesTheSharedAndTheVariantRequirementsAndNoVariants() {
        ScenarioCompatibility shared = new ScenarioCompatibility(
                CompatibilityRequirements.of(new CompatibilityRequirement.ApiVersions(HEARTBEAT, ApiVersionRange.of(0, 1))),
                ClientProfile.undeclared());
        Scenario resolved = scenario(List.of(), shared, CONSUMER, CLASSIC).resolve(CONSUMER);

        assertThat(resolved.variants()).isEmpty();
        assertThat(resolved.compatibility().requirements().all()).hasSize(2);
        assertThat(resolved.steps()).isEqualTo(CONSUMER.steps());
    }

    @Test
    void sharedStepsAreRejectedBecauseTheyWouldBeAmbiguousWithVariantSteps() {
        assertThatThrownBy(() -> scenario(List.of(injectOn(JOIN_GROUP)), ScenarioCompatibility.none(), CONSUMER, CLASSIC))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void duplicateVariantNamesAreRejected() {
        ScenarioVariant twin = new ScenarioVariant("classic-protocol", CompatibilityRequirements.none(), List.of());

        assertThatThrownBy(() -> scenario(List.of(), ScenarioCompatibility.none(), CLASSIC, twin))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void aVariantThatContradictsTheSharedRequirementsIsRejectedWhenTheScenarioIsConstructed() {
        ScenarioCompatibility shared = new ScenarioCompatibility(
                CompatibilityRequirements.of(CompatibilityRequirement.Feature.disabled(KnownCompatibilityIds.CONSUMER_GROUP_PROTOCOL)),
                ClientProfile.undeclared());

        assertThatThrownBy(() -> scenario(List.of(), shared, CONSUMER, CLASSIC))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("contradictory");
    }

    @Test
    void aScenarioWithoutVariantsBehavesAsBefore() {
        Scenario plain = scenario(List.of(injectOn(JOIN_GROUP)), ScenarioCompatibility.none());

        assertThat(plain.hasVariants()).isFalse();
        assertThat(ids(plain.requiredCapabilities())).anyMatch(id -> id.contains("api-11"));
    }

    @Test
    void aVariantCannotBeResolvedFromAnotherScenario() {
        Scenario scenario = scenario(List.of(), ScenarioCompatibility.none(), CLASSIC);

        assertThatThrownBy(() -> scenario.resolve(CONSUMER)).isInstanceOf(IllegalArgumentException.class);
    }

    // --- selection ---

    private static VariantSelector.Selection select(Verdict consumer, Verdict classic) {
        return VariantSelector.select(List.of(
                new VariantSelector.Candidate(CONSUMER, consumer), new VariantSelector.Candidate(CLASSIC, classic)));
    }

    @Test
    void exactlyOneSatisfiedWithTheRestUnsatisfiedIsSelected() {
        assertThat(select(Verdict.SATISFIED, Verdict.UNSATISFIED))
                .isEqualTo(new VariantSelector.Selection.Selected(CONSUMER));
        assertThat(select(Verdict.UNSATISFIED, Verdict.SATISFIED))
                .isEqualTo(new VariantSelector.Selection.Selected(CLASSIC));
    }

    @Test
    void moreThanOneSatisfiedIsAmbiguousAndNeverResolvedByOrder() {
        assertThat(select(Verdict.SATISFIED, Verdict.SATISFIED))
                .isEqualTo(new VariantSelector.Selection.Ambiguous(List.of(CONSUMER, CLASSIC)));
    }

    @Test
    void anIndeterminateVariantBlocksSelectionEvenWhenAnotherIsSatisfied() {
        assertThat(select(Verdict.INDETERMINATE, Verdict.SATISFIED))
                .isEqualTo(new VariantSelector.Selection.Unresolved(List.of(CONSUMER)));
        assertThat(select(Verdict.INDETERMINATE, Verdict.UNSATISFIED))
                .isEqualTo(new VariantSelector.Selection.Unresolved(List.of(CONSUMER)));
        assertThat(select(Verdict.INDETERMINATE, Verdict.INDETERMINATE))
                .isInstanceOf(VariantSelector.Selection.Unresolved.class);
    }

    @Test
    void ambiguityIsEstablishedEvenIfAnotherVariantIsIndeterminate() {
        assertThat(VariantSelector.select(List.of(
                        new VariantSelector.Candidate(CONSUMER, Verdict.SATISFIED),
                        new VariantSelector.Candidate(CLASSIC, Verdict.SATISFIED),
                        new VariantSelector.Candidate(
                                new ScenarioVariant("third", CompatibilityRequirements.none(), List.of()),
                                Verdict.INDETERMINATE))))
                .isInstanceOf(VariantSelector.Selection.Ambiguous.class);
    }

    @Test
    void whenEveryVariantIsUnsatisfiedNoneApplies() {
        assertThat(select(Verdict.UNSATISFIED, Verdict.UNSATISFIED))
                .isInstanceOf(VariantSelector.Selection.NoneApplies.class);
    }

    // --- premises ---

    @Test
    void aPremiseHoldsOnlyWhenARequestOfThatApiAtAnAcceptedVersionWasObserved() {
        List<RuntimePremise> premises = List.of(new RuntimePremise.ApiVersionObserved(HEARTBEAT, ApiVersionRange.of(0, 1)));

        assertThat(PremiseEvaluator.violations(premises, List.of(observed(HEARTBEAT, 1)))).isEmpty();
        assertThat(PremiseEvaluator.violations(premises, List.of(observed(HEARTBEAT, 2)))).hasSize(1);
        assertThat(PremiseEvaluator.violations(premises, List.of(observed(JOIN_GROUP, 0)))).hasSize(1);
        assertThat(PremiseEvaluator.violations(premises, List.of())).hasSize(1);
        // Any short can be observed, including a malformed negative version: outside the range, never an exception.
        assertThat(PremiseEvaluator.violations(premises, List.of(observed(HEARTBEAT, -1)))).hasSize(1);
    }
}
