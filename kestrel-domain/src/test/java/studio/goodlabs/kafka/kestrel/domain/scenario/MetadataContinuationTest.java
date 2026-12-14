// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.*;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import static org.junit.jupiter.api.Assertions.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

class MetadataContinuationTest {
    @Test void givenMetadataExpectation_whenPartitionIsDuplicated_thenDefinitionIsRefused() {
        var partition = new studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle.MetadataPartition(0,0,OptionalInt.of(-1),List.of(),List.of());
        assertThrows(IllegalArgumentException.class, () -> new studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle.Metadata(studio.goodlabs.kafka.kestrel.domain.identity.ActionRef.generated(2),0,List.of(partition,partition),List.of()));
    }
    @Test void givenUnarmedRule_whenDisarming_thenScenarioIsInvalid() {
        assertTrue(Steps.problem(List.of(new Step.StartWorkload(),new Step.AwaitWorkloadCheckpoint("ready"),new Step.DisarmFault(new RuleId("absent")),new Step.ResumeWorkload("ready"),new Step.AwaitWorkload())).isPresent());
    }
    @Test void givenHoldRule_whenDisarmingAsOrdinaryFault_thenScenarioIsInvalid() {
        var id=new RuleId("held");
        var rule=new FaultRule(id,RequestSelector.of(KafkaApiKey.of(0),"orders",0,new Occurrence(1,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_APPLY,new RuleAction.HoldRequest());
        assertTrue(Steps.problem(List.of(new Step.Inject(rule),new Step.StartWorkload(),new Step.AwaitWorkloadCheckpoint("ready"),new Step.DisarmFault(id),new Step.ResumeWorkload("ready"),new Step.AwaitWorkload())).isPresent());
    }
    @Test void givenNewDefinitions_whenInstantiated_thenTypedMetadataAndDisarmAreDeclared() {
        var election=Catalogue.instantiate("metadata.election-window","3",Map.of());
        assertTrue(election.actorWorkload().orElseThrow().operations().stream().anyMatch(WireMetadata.class::isInstance));
        assertTrue(election.scenario().steps().stream().anyMatch(Step.DisarmFault.class::isInstance));
    }
}
