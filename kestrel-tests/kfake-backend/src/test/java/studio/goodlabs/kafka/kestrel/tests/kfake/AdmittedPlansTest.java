// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Exhaustive qualification must cover every exact (id, revision) it advertises. A sweep that resolved a plan by id would run one
 * revision's definition for every revision of that id and leave a newly registered revision unqualified while looking complete.
 */
class AdmittedPlansTest {
    private static final String ID = "produce.acknowledgment-modes";

    private static Catalogue.Entry atRevision(Catalogue.Entry from, String revision) {
        return new Catalogue.Entry(from.id(), revision, from.description(), from.definition(), from.parameters(), from.arguments(), from.topic(),
                from.group(), from.phases(), from.instructions(), from.nonIdempotentProducer(), from.maxClientTarget());
    }

    @Test void everyAdmittedRevisionOfOneIdIsSelectedWithItsOwnDefinition() {
        var second = Catalogue.instantiate(ID, "2", Map.of());
        var third = atRevision(Catalogue.instantiate(ID, "2", Map.of("topic", "another-topic")), "3");
        assertThat(third.definition()).as("the two revisions are different definitions").isNotEqualTo(second.definition());

        var plans = AdmittedPlans.of(List.of(second, third), e -> true);

        assertThat(plans).extracting(AdmittedPlans.Plan::label).containsExactly(ID + "@2", ID + "@3");
        assertThat(plans.get(0).definition()).isEqualTo(second.definition());
        assertThat(plans.get(1).definition()).isEqualTo(third.definition());
        assertThat(plans.get(0).definition()).isNotEqualTo(plans.get(1).definition());
    }

    @Test void aRevisionTheExecutorDoesNotAdmitIsNotSelectedAndItsSiblingIs() {
        var second = Catalogue.instantiate(ID, "2", Map.of());
        var third = atRevision(Catalogue.instantiate(ID, "2", Map.of("topic", "another-topic")), "3");
        var plans = AdmittedPlans.of(List.of(second, third), e -> e.revision().equals("3"));
        assertThat(plans).extracting(AdmittedPlans.Plan::label).containsExactly(ID + "@3");
    }

    @Test void theRealCatalogueYieldsOnePlanPerRegisteredActorRevisionAndNeverCollapsesAnId() {
        var plans = AdmittedPlans.of(e -> true);
        var expected = Catalogue.list().stream().filter(e -> e.actorWorkload().isPresent()).map(e -> e.id() + "@" + e.revision()).toList();
        assertThat(plans).extracting(AdmittedPlans.Plan::label).containsExactlyElementsOf(expected);
        assertThat(plans.stream().map(AdmittedPlans.Plan::label).collect(Collectors.toSet())).hasSameSizeAs(plans);
    }
}
