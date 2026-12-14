// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Actor;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Close;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Fixed;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Open;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Produce;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Record;

/**
 * Action identity is one concept: a name the author chose, or an id the builder generated from the action's position. The two are
 * ordinary alternatives of one plan, in any order, and a plan of generated ids is no separate mode (#525, the identity review).
 */
class PlanBuilderTest {
    private static Produce send() { return new Produce("w", List.of(new Record(new Fixed(0), "v"))); }

    @Test void generatedAndNamedIdsMixInAnyOrderInOnePlan() {
        var plan = new PlanBuilder();
        var open = plan.addGenerated(new Open("w"));
        var sent = plan.add("send", send());
        var close = plan.addGenerated(new Close("w"));
        var built = plan.build("t", List.of(Actor.producer("w", 1)));

        assertEquals(List.of(ActionId.generated(1), ActionId.named("send"), ActionId.generated(3)), built.ids());
        assertEquals(ActionRef.generated(1), open);
        assertEquals(ActionRef.of("send"), sent);
        assertEquals(ActionRef.generated(3), close);
        assertTrue(built.find(sent).orElseThrow() instanceof Produce);
    }

    @Test void aNamedActionMayPrecedeAGeneratedOneAndTheGeneratedIdNamesItsPosition() {
        var plan = new PlanBuilder();
        plan.add("open", new Open("w"));
        var sent = plan.addGenerated(send());
        assertEquals(ActionRef.generated(2), sent);
        assertEquals(sent, plan.last());
    }

    @Test void aNameCanNeverSpellAGeneratedIdSoTheTwoNeverCollide() {
        var refusal = assertThrows(IllegalArgumentException.class, () -> new PlanBuilder().add("#1", new Open("w")));
        assertTrue(refusal.getMessage().contains("generated"), refusal.getMessage());
    }

    @Test void aGeneratedIdIsRecognisedAndKeepsItsPosition() {
        assertTrue(ActionId.generated(7).isGenerated());
        assertEquals(7, ActionId.generated(7).generatedOrdinal());
        assertFalse(ActionId.named("send").isGenerated());
        assertThrows(IllegalStateException.class, () -> ActionId.named("send").generatedOrdinal());
        assertThrows(IllegalArgumentException.class, () -> ActionId.generated(0));
    }

    @Test void aDuplicateNameIsStillRefusedBesideGeneratedIds() {
        var plan = new PlanBuilder();
        plan.addGenerated(new Open("w"));
        plan.add("send", send());
        assertThrows(IllegalArgumentException.class, () -> plan.add("send", send()));
    }

    @Test void aWholePlanOfGeneratedIdsIsAStaticFactory() {
        var built = PlanBuilder.generated("t", List.of(Actor.producer("w", 1)), List.of(new Open("w"), send(), new Close("w")));
        assertEquals(List.of(ActionId.generated(1), ActionId.generated(2), ActionId.generated(3)), built.ids());
    }
}
