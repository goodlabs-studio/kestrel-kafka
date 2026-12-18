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
import org.junit.jupiter.api.Tag;

/**
 * Action identity is one concept: a name the author chose, or an id the builder generated from the action's position. The two are
 * ordinary alternatives of one plan, in any order, and a plan of generated ids is no separate mode (#525, the identity review).
 */
@Tag("slice:S5")
class PlanBuilderTest {
    private static Produce send() { return new Produce("w", List.of(new Record(new Fixed(0), "v"))); }

    @Test void generatedAndNamedIdsMixInAnyOrderInOnePlan() {
        var plan = new PlanBuilder();
        var open = plan.operation(new Open("w")).ref();
        var sent = plan.operation("send", send()).ref();
        var close = plan.operation(new Close("w")).ref();
        var built = plan.build("t", List.of(Actor.producer("w", 1)));

        assertEquals(List.of(ActionId.generated(1), ActionId.named("send"), ActionId.generated(3)), built.ids());
        assertEquals(ActionRef.generated(1), open);
        assertEquals(ActionRef.of("send"), sent);
        assertEquals(ActionRef.generated(3), close);
        assertTrue(built.find(sent).orElseThrow() instanceof Produce);
    }

    @Test void aNamedActionMayPrecedeAGeneratedOneAndTheGeneratedIdNamesItsPosition() {
        var plan = new PlanBuilder();
        plan.operation("open", new Open("w"));
        var sent = plan.operation(send());
        assertEquals(ActionRef.generated(2), sent.ref());
    }

    @Test void aNameCanNeverSpellAGeneratedIdSoTheTwoNeverCollide() {
        var refusal = assertThrows(IllegalArgumentException.class, () -> new PlanBuilder().operation("#1", new Open("w")));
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
        plan.operation(new Open("w"));
        plan.operation("send", send());
        assertThrows(IllegalArgumentException.class, () -> plan.operation("send", send()));
    }

    @Test void aWholePlanOfGeneratedIdsIsAppendedInOrder() {
        var built = new PlanBuilder().operations(List.of(new Open("w"), send(), new Close("w"))).build("t",List.of(Actor.producer("w", 1)));
        assertEquals(List.of(ActionId.generated(1), ActionId.generated(2), ActionId.generated(3)), built.ids());
    }
}
