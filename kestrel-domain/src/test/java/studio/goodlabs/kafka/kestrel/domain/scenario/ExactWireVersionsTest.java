// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ApiVersionRange;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirement.ApiVersions;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;

/**
 * Exact-wire version legality (#525, S20; algebra F6, fixture 6). An exact-wire action states the protocol version it exchanges and
 * holds no list of the versions that exist: whether the target supports that version is decided at preflight against what the target
 * presents, from the requirement the plan itself implies. These tests state that implication and that no constructor decides it.
 */
class ExactWireVersionsTest {
    private static ActorWorkload plan(ActorWorkload.Action... actions) {
        var all = new ArrayList<ActorWorkload.Action>();
        all.add(new ActorWorkload.Open("w"));
        all.add(new ActorWorkload.WireConnect("w", 0, 20_000));
        all.addAll(List.of(actions));
        all.add(new ActorWorkload.Close("w"));
        return PlanBuilder.legacy("orders", List.of(ActorWorkload.Actor.wire("w")), all);
    }

    private static ApiVersions exactly(KafkaApiKey api, int version) { return new ApiVersions(api, ApiVersionRange.exactly(version)); }

    @Test void everyExactWireActionImpliesTheVersionOfItsOwnApi() {
        var derived = ExactWireVersions.of(plan(
                new ActorWorkload.WireProduce("w", 0, 10, "v", 0, 20_000),
                new ActorWorkload.WireListOffset("w", 0, 7, -1, 0, 20_000),
                new ActorWorkload.WirePartitionRead("w", 0, ActorWorkload.PartitionReadOperation.FETCH, 12, -1, 0, 20_000),
                new ActorWorkload.WirePartitionRead("w", 0, ActorWorkload.PartitionReadOperation.LIST_OFFSETS, 6, -1, 0, 20_000),
                new ActorWorkload.WireInitProducerId("w", 4, 20_000)));
        assertEquals(List.of(exactly(KnownKafkaIds.PRODUCE, 10), exactly(KnownKafkaIds.LIST_OFFSETS, 7), exactly(KnownKafkaIds.FETCH, 12),
                exactly(KnownKafkaIds.LIST_OFFSETS, 6), exactly(KnownKafkaIds.INIT_PRODUCER_ID, 4)), derived);
    }

    @Test void theSameVersionOfTheSameApiIsImpliedOnceAndDifferentVersionsAreEachImplied() {
        var derived = ExactWireVersions.of(plan(
                new ActorWorkload.WireProduce("w", 0, 7, "a", 0, 20_000),
                new ActorWorkload.WireProduce("w", 0, 7, "b", 0, 20_000),
                new ActorWorkload.WireAcksProduce("w", 0, 3, 1, "c", ActorWorkload.AcksMode.ACKED, 20_000)));
        assertEquals(List.of(exactly(KnownKafkaIds.PRODUCE, 7), exactly(KnownKafkaIds.PRODUCE, 3)), derived);
    }

    @Test void aPlanWithNoExactWireActionImpliesNothing() {
        assertTrue(ExactWireVersions.of(plan(new ActorWorkload.Checkpoint("c"))).isEmpty());
    }

    @Test void noConstructorDecidesWhichVersionsExistSoAVersionTheTargetMayLackIsStillAnAction() {
        // legality is the target's to state at preflight: these were refused by a literal range before and are now valid requests
        assertDoesNotThrow(() -> new ActorWorkload.WireProduce("w", 0, 11, "v", 0, 20_000));
        assertDoesNotThrow(() -> new ActorWorkload.WireProduce("w", 0, 9, "v", 0, 20_000));
        assertDoesNotThrow(() -> new ActorWorkload.WireListOffset("w", 0, 9, -1, 0, 20_000));
        assertDoesNotThrow(() -> new ActorWorkload.WireInitProducerId("w", 6, 20_000));
        assertDoesNotThrow(() -> new ActorWorkload.WireBatchProduce("w", 9, 1, List.of(new ActorWorkload.ProduceEntity(new studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition("orders", 0), "v", java.util.Set.of(0))), 20_000));
        assertDoesNotThrow(() -> new ActorWorkload.WireAcksProduce("w", 0, 9, 1, "v", ActorWorkload.AcksMode.ACKED, 20_000));
        assertDoesNotThrow(() -> new ActorWorkload.WirePartitionRead("w", 0, ActorWorkload.PartitionReadOperation.FETCH, 17, -1, 0, 20_000));
    }

    @Test void aDefinitionCarriesExactlyTheVersionsItsPlanExchangesWhateverTheScenarioItWasBuiltFromCarried() {
        int exchanging = 0;
        for (var entry : Catalogue.list()) {
            var plan = entry.actorWorkload();
            if (plan.isEmpty()) continue;
            var derived = ExactWireVersions.of(plan.get());
            assertEquals(derived, entry.definition().scenario().compatibility().exactWire(), entry.id());
            // the versions are never an authored requirement: authored emptiness is unchanged by them
            assertTrue(entry.definition().scenario().compatibility().isEmpty() == entry.scenario().compatibility().isEmpty(), entry.id());
            if (!derived.isEmpty()) exchanging++;
        }
        assertTrue(exchanging >= 30, "the catalogue exchanges exact-wire versions in many recipes: " + exchanging);
        var replicas = Catalogue.list().stream().filter(e -> e.actorWorkload().map(p -> p.operations().stream().anyMatch(a -> a instanceof ActorWorkload.WireProduce w && w.version() == 10)).orElse(false)).findFirst().orElseThrow();
        assertTrue(replicas.definition().scenario().compatibility().exactWire().contains(exactly(KnownKafkaIds.PRODUCE, 10)));
    }

    @Test void aVersionThatCannotBeAProtocolVersionIsStillRefusedAsMalformed() {
        assertThrows(IllegalArgumentException.class, () -> new ActorWorkload.WireProduce("w", 0, -1, "v", 0, 20_000));
        assertThrows(IllegalArgumentException.class, () -> new ActorWorkload.WireProduce("w", 0, Short.MAX_VALUE + 1, "v", 0, 20_000));
        assertThrows(IllegalArgumentException.class, () -> new ActorWorkload.WireListOffset("w", 0, -1, -1, 0, 20_000));
    }
}
