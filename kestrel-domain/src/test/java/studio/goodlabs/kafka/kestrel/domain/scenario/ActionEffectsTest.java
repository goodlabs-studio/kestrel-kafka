// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.junit.jupiter.api.Assertions.*;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Action;

/**
 * Every workload action is classified, and only {@code NONE} and {@code READ_ONLY} can be considered for an additive insertion
 * (operation and evidence algebra 3.7, #525 S6). The classification is data; this test is what makes a new action fail until it has one.
 */
class ActionEffectsTest {
    @Test void everyActionOfTheSealedVocabularyHasAClassification() {
        Set<Class<?>> vocabulary = new HashSet<>(List.of(Action.class.getPermittedSubclasses()));
        var classified = new HashSet<Class<?>>(ActionEffects.classified());
        var missing = new HashSet<>(vocabulary);
        missing.removeAll(classified);
        assertTrue(missing.isEmpty(), "an action is added to the vocabulary only together with its effect and footprint: " + missing);
        classified.removeAll(vocabulary);
        assertTrue(classified.isEmpty(), "a rule for an action that does not exist: " + classified);
    }

    @Test void onlyNoneAndReadOnlyActionsMayBeInsertedAndEveryOtherEffectIsEffectful() {
        for (var effect : Effect.values()) assertEquals(effect == Effect.NONE || effect == Effect.READ_ONLY, effect.mayBeInserted(), effect.name());
        assertEquals(Effect.READ_ONLY, Effect.NONE.and(Effect.READ_ONLY));
        assertEquals(Effect.WRITES_LOG, Effect.READ_ONLY.and(Effect.WRITES_LOG));
        assertEquals(Effect.NONE, Effect.NONE.and(Effect.NONE));
    }

    @Test void aReadIsReadOnlyYetItsFootprintIsNeverEmpty() {
        var read = ActionEffects.classify(new ActorWorkload.Readback(List.of(new Catalogue.ExpectedRecord(0, 0, null, "a"))), "orders");
        assertEquals(Effect.READ_ONLY, read.effect());
        assertFalse(read.footprint().isEmpty(), "READ_ONLY is not experiment-neutral: a read sends requests from a new connection");
        assertEquals(Set.of(1, 2, 3), read.footprint().apiKeys());
        assertEquals(Set.of("orders"), read.footprint().topics());
        assertTrue(read.footprint().newConnection());
        assertFalse(read.footprint().existingClient());
    }

    @Test void aWaitIsNoneYetItConsumesTimeAndSoNeedsASlot() {
        var wait = ActionEffects.classify(new ActorWorkload.WaitInterval(100), "orders");
        assertEquals(Effect.NONE, wait.effect());
        assertTrue(wait.footprint().time());
        assertFalse(wait.footprint().isEmpty(), "WaitInterval is NONE and changes timing, which is what absence evidence measures");
    }

    @Test void onlyAPurelyLocalActionHasAnEmptyFootprint() {
        var empties = new java.util.ArrayList<String>();
        for (var type : ActionEffects.classified()) {
            Action sample = null;
            if (type == ActorWorkload.BindPartition.class) sample = new ActorWorkload.BindPartition("writer", "p");
            if (sample == null) continue;
            var c = ActionEffects.classify(sample, "orders");
            if (c.effect().mayBeInserted() && c.footprint().isEmpty()) empties.add(type.getSimpleName());
        }
        assertEquals(List.of("BindPartition"), empties);
    }

    @Test void effectfulActionsAreRefusedBeforeTheirFootprintIsEverConsidered() {
        var produce = ActionEffects.classify(new ActorWorkload.Produce("writer", List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(0), "x")), 1000), "orders");
        assertEquals(Effect.WRITES_LOG, produce.effect());
        assertFalse(produce.effect().mayBeInserted());
        assertEquals(Effect.CONNECTION, ActionEffects.classify(new ActorWorkload.Open("writer"), "orders").effect());
        assertEquals(Effect.OTHER, ActionEffects.classify(new ActorWorkload.Metadata("writer"), "orders").effect(), "unclassified by the algebra: fails closed");
    }

    @Test void aMetadataRequestThatMayCreateATopicIsAnAdminEffectNotARead() {
        var creating = new ActorWorkload.WireMetadata("probe", "orders", 12, 0, List.of(), List.of(), 1000, true, false);
        assertEquals(Effect.ADMIN, ActionEffects.classify(creating, "orders").effect());
        var reading = new ActorWorkload.WireMetadata("probe", "orders", 12, 0, List.of(), List.of(), 1000, false, false);
        assertEquals(Effect.READ_ONLY, ActionEffects.classify(reading, "orders").effect());
    }
}
