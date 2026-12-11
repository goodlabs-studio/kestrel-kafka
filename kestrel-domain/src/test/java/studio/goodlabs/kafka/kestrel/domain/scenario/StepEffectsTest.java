// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;

/** An inserted step is an effect on the experiment exactly as an inserted action is (constraint C5, #525 S6). */
class StepEffectsTest {
    private static final TopicPartition PARTITION = new TopicPartition("orders", 0);

    private static Step.Witness witness() {
        return new Step.Witness("w", new StateRequest(new StateQuery.PartitionOffsets(Set.of(PARTITION)), ConsistencyGuarantee.AT_LEAST_FRONTIER),
                Step.WitnessTiming.WHEN_REACHED);
    }

    @Test void aWitnessIsReadOnlyYetItsFootprintIsNotEmpty() {
        var c = StepEffects.classify(witness());
        assertEquals(Effect.READ_ONLY, c.effect());
        assertFalse(c.footprint().isEmpty());
        assertEquals(Set.of("orders"), c.footprint().topics());
        assertTrue(c.footprint().newConnection());
    }

    @Test void aWaitIsNoneYetConsumesTime() {
        var c = StepEffects.classify(new Step.AwaitFaultApplied(new RuleId("r"), Duration.ofSeconds(1)));
        assertEquals(Effect.NONE, c.effect());
        assertTrue(c.footprint().time());
    }

    @Test void faultsMutationsAndSynchronizationAreEffectful() {
        assertEquals(Effect.OTHER, StepEffects.classify(new Step.DisarmFault(new RuleId("r"))).effect());
        assertEquals(Effect.OTHER, StepEffects.classify(new Step.Mutate(new ClusterMutation.MoveLeader(PARTITION, new BrokerId(0)))).effect());
        assertEquals(Effect.OTHER, StepEffects.classify(new Step.Barrier("b")).effect());
        assertEquals(Effect.OTHER, StepEffects.classify(new Step.AwaitSignal("s")).effect());
        assertEquals(Effect.OTHER, StepEffects.classify(new Step.StartWorkload()).effect());
    }

    @Test void aCompositeIsAsEffectfulAsItsPartsAndAlwaysConsumesTimeWhenItRepeats() {
        var disarm = new Step.DisarmFault(new RuleId("r"));
        assertEquals(Effect.OTHER, StepEffects.classify(new Step.Repeat("again", 2, List.of(witness(), disarm), Optional.empty())).effect());
        var repeated = StepEffects.classify(new Step.Repeat("again", 2, List.of(witness()), Optional.empty()));
        assertEquals(Effect.READ_ONLY, repeated.effect());
        assertTrue(repeated.footprint().time() && repeated.footprint().newConnection());
        assertEquals(Effect.NONE, StepEffects.classify(List.of()).effect());
        assertTrue(StepEffects.classify(List.of()).footprint().isEmpty());
    }
}
