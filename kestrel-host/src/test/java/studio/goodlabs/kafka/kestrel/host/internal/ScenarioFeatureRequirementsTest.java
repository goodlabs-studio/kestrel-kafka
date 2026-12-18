// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.host.internal;

import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.assertThat;
import studio.goodlabs.kafka.kestrel.definition.ScenarioFeatureRequirements;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirements;
import studio.goodlabs.kafka.kestrel.domain.scenario.*;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;

class ScenarioFeatureRequirementsTest {
    @Test
    void requirementsCoverAnUnselectedVariantAndItsNestedSteps() {
        var base = Catalogue.list().get(0).scenario();
        var nested = new Step.Repeat("compaction", 1,
                List.of(new Step.Mutate(new ClusterMutation.CompactLogs())), Optional.empty());
        var variant = new ScenarioVariant("with-compaction", CompatibilityRequirements.none(), List.of(nested));
        var other = new ScenarioVariant("plain", CompatibilityRequirements.none(), List.of());
        var scenario = new Scenario("variants", base.cluster(), base.requirements(), List.of(), base.assertions(),
                base.deadline(), base.compatibility(), List.of(other, variant));
        var required = ScenarioFeatureRequirements.of(scenario, new studio.goodlabs.kafka.kestrel.domain.scenario.WorkloadContract.None());
        assertThat(required).contains("cluster.mutation.compact-logs.v1");
        assertThat(ScenarioFeatureRequirements.missing(required, List.of())).contains("cluster.mutation.compact-logs.v1");
    }
}
