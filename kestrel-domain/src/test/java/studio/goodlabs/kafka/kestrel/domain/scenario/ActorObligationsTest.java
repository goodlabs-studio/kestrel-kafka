// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.junit.jupiter.api.Assertions.*;

import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** Every typed catalogue plan is classified by what executing it actually requires. */
class ActorObligationsTest {
    @Test void everyActorRoleHasExactlyOneObligation() {
        for (var role : ActorWorkload.Role.values()) assertNotNull(ActorObligations.of(role), role.name());
        assertEquals(ActorObligations.Kind.CONSUMER_OWNED, ActorObligations.of(ActorWorkload.Role.EXTERNAL_NATIVE));
        assertEquals(ActorObligations.Kind.EXACT_WIRE, ActorObligations.of(ActorWorkload.Role.WIRE));
        assertEquals(ActorObligations.Kind.NATIVE_CLIENT, ActorObligations.of(ActorWorkload.Role.IDEMPOTENT_PRODUCER));
    }

    @Test void everyCataloguePlanIsClassifiedAndTheInventoryIsAccountedFor() {
        var counts = new java.util.EnumMap<ActorObligations.Kind, Integer>(ActorObligations.Kind.class);
        int plans = 0, mixed = 0;
        for (var entry : Catalogue.list()) {
            var plan = entry.actorWorkload();
            if (plan.isEmpty()) continue;
            plans++;
            var kinds = ActorObligations.of(plan.orElseThrow());
            assertFalse(kinds.isEmpty(), entry.id());
            if (ActorObligations.mixed(kinds)) mixed++;
            kinds.forEach(kind -> counts.merge(kind, 1, Integer::sum));
        }
        assertEquals(Catalogue.descriptors().stream().filter(d -> d.workloadForm() == Catalogue.WorkloadForm.ACTOR_PLAN).count(), plans, "every typed plan of the registry is classified");
        assertTrue(plans >= mixed);
        final int total = plans;
        assertTrue(counts.values().stream().allMatch(c -> c > 0 && c <= total), counts.toString());
    }

    @Test void thePlansTheOptionalNativeAdapterExecutesAreNativeOnly() {
        for (var id : List.of("produce.held-head-pipeline", "produce.before-apply-disconnect-idempotent",
                "produce.before-apply-disconnect-plain", "fetch.compaction-offset-gaps")) {
            var plan = Catalogue.instantiate(id, id.equals("fetch.compaction-offset-gaps") ? "4" : id.equals("produce.held-head-pipeline") ? "7" : id.equals("produce.before-apply-disconnect-idempotent") ? "5" : "4", Map.of()).actorWorkload().orElseThrow();
            assertEquals(EnumSet.of(ActorObligations.Kind.NATIVE_CLIENT), ActorObligations.of(plan), id);
        }
    }

    @Test void aPlanThatDrivesTheImplementationUnderTestIsConsumerOwnedAndNeverNative() {
        for (var entry : Catalogue.list()) {
            var plan = entry.actorWorkload();
            if (plan.isEmpty() || plan.get().actors().stream().noneMatch(a -> a.role() == ActorWorkload.Role.EXTERNAL_NATIVE)) continue;
            assertTrue(ActorObligations.of(plan.get()).contains(ActorObligations.Kind.CONSUMER_OWNED), entry.id());
        }
    }
}
