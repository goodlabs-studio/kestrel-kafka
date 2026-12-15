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
import org.junit.jupiter.api.Tag;

/**
 * Exact-wire version legality (#525, S20; algebra F6, fixture 6). An exact-wire action states the protocol version it exchanges and
 * holds no list of the versions that exist: whether the target supports that version is decided at preflight against what the target
 * presents, from the requirement the plan itself implies. These tests state that implication and that no constructor decides it.
 */
@Tag("slice:S20")
class ExactWireVersionsTest {
    private static ActorWorkload plan(ActorWorkload.Action... actions) {
        var all = new ArrayList<ActorWorkload.Action>();
        all.add(new ActorWorkload.Open("w"));
        all.add(new ActorWorkload.WireConnect("w", 0, 20_000));
        all.addAll(List.of(actions));
        all.add(new ActorWorkload.Close("w"));
        return new PlanBuilder().operations(all).build("orders",List.of(ActorWorkload.Actor.wire("w")));
    }

    private static ApiVersions exactly(KafkaApiKey api, int version) { return new ApiVersions(api, ApiVersionRange.exactly(version)); }

    @Test void everyExactWireActionImpliesTheVersionOfItsOwnApi() {
        var derived = ExactWireVersions.of(plan(
                new ActorWorkload.WireProduce("w", 0, 10, "v", 20_000),
                new ActorWorkload.WireListOffset("w", 0, 7, -1, 20_000),
                new ActorWorkload.WirePartitionRead("w", 0, ActorWorkload.PartitionReadOperation.FETCH, 12, -1, 20_000),
                new ActorWorkload.WirePartitionRead("w", 0, ActorWorkload.PartitionReadOperation.LIST_OFFSETS, 6, -1, 20_000),
                new ActorWorkload.WireInitProducerId("w", 4, 20_000)));
        assertEquals(List.of(exactly(KnownKafkaIds.PRODUCE, 10), exactly(KnownKafkaIds.LIST_OFFSETS, 7), exactly(KnownKafkaIds.FETCH, 12),
                exactly(KnownKafkaIds.LIST_OFFSETS, 6), exactly(KnownKafkaIds.INIT_PRODUCER_ID, 4)), derived);
    }

    @Test void theExchangesWhoseVersionTheShapeOfTheirRequestFixesAreAskedOfTheTargetLikeAnyOtherVersion() {
        // every such action of the catalogue implies the version its own request sends, stated here independently of the derivation
        var seen = new java.util.TreeSet<String>();
        for (var entry : Catalogue.list()) {
            var plan = entry.actorWorkload();
            if (plan.isEmpty()) continue;
            var derived = ExactWireVersions.of(plan.get());
            for (var action : plan.get().operations()) {
                ApiVersions expected = null;
                if (action instanceof ActorWorkload.WireThrottleProbe a) expected = exactly(switch (a.api()) { case PRODUCE -> KnownKafkaIds.PRODUCE; case FETCH -> KnownKafkaIds.FETCH; case METADATA -> KnownKafkaIds.METADATA; }, a.version());
                else if (action instanceof ActorWorkload.TopicAdmin a && a.version().isPresent()) expected = exactly(KafkaApiKey.of(switch (a.kind()) { case CREATE -> 19; case DELETE -> 20; case EXPAND -> 37; case SET_CONFIG -> 44; case DESCRIBE_CONFIG -> 32; }), a.version().getAsInt());
                else if (action instanceof ActorWorkload.TransactionExchange a) expected = switch (a.operation()) {
                    case DISCOVER -> exactly(KafkaApiKey.of(10), 3);
                    case INIT -> exactly(KafkaApiKey.of(22), a.version().orElse(3));
                    case ENROL -> exactly(KafkaApiKey.of(24), 3);
                    case PRODUCE -> exactly(KafkaApiKey.of(0), 7);
                    case END -> exactly(KafkaApiKey.of(26), a.version().orElse(3));
                };
                if (expected == null) continue;
                assertTrue(derived.contains(expected), entry.id() + ": " + action.getClass().getSimpleName() + " implies " + expected);
                seen.add(action.getClass().getSimpleName());
            }
        }
        assertEquals(java.util.Set.of("TopicAdmin", "TransactionExchange", "WireThrottleProbe"), seen, "the catalogue exercises each of the three exchanges");
    }

    @Test void theNativeRouteOfAnAdminOperationStatesNoVersionAndAProbeOfAnUnsupportedVersionIsNeverAskedAboutThatVersion() {
        // the native route is the client library's own request: the plan states no version to judge
        assertTrue(ExactWireVersions.of(plan(new ActorWorkload.TopicAdmin("w", ActorWorkload.TopicAdminKind.DELETE,
                List.of(new ActorWorkload.TopicAdminResource("t", 0, "", "")), 20_000))).isEmpty());
        // a pair probe is about a version the target may reject: its rejection is the behaviour under test, so it is no requirement
        assertTrue(ExactWireVersions.of(plan(new ActorWorkload.ProtocolProbePair("w", 0, 99, ActorWorkload.ProbeRoute.ANY_BROKER, "plain", "tagged",
                new studio.goodlabs.kafka.kestrel.domain.kafka.UnknownBodyTag(1, new byte[] {1}), 20_000))).isEmpty());
    }

    @Test void theSameVersionOfTheSameApiIsImpliedOnceAndDifferentVersionsAreEachImplied() {
        var derived = ExactWireVersions.of(plan(
                new ActorWorkload.WireProduce("w", 0, 7, "a", 20_000),
                new ActorWorkload.WireProduce("w", 0, 7, "b", 20_000),
                new ActorWorkload.WireAcksProduce("w", 0, 3, 1, "c", false, 20_000)));
        assertEquals(List.of(exactly(KnownKafkaIds.PRODUCE, 7), exactly(KnownKafkaIds.PRODUCE, 3)), derived);
    }

    @Test void aPlanWithNoExactWireActionImpliesNothing() {
        assertTrue(ExactWireVersions.of(plan(new ActorWorkload.Checkpoint("c"))).isEmpty());
    }

    @Test void noConstructorDecidesWhichVersionsExistSoAVersionTheTargetMayLackIsStillAnAction() {
        // legality is the target's to state at preflight: these were refused by a literal range before and are now valid requests
        assertDoesNotThrow(() -> new ActorWorkload.WireProduce("w", 0, 11, "v", 20_000));
        assertDoesNotThrow(() -> new ActorWorkload.WireProduce("w", 0, 9, "v", 20_000));
        assertDoesNotThrow(() -> new ActorWorkload.WireListOffset("w", 0, 9, -1, 20_000));
        assertDoesNotThrow(() -> new ActorWorkload.WireInitProducerId("w", 6, 20_000));
        assertDoesNotThrow(() -> new ActorWorkload.WireBatchProduce("w", 9, 1, List.of(new ActorWorkload.ProduceEntity(new studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition("orders", 0),"v")), 20_000));
        assertDoesNotThrow(() -> new ActorWorkload.WireAcksProduce("w", 0, 9, 1, "v", false, 20_000));
        assertDoesNotThrow(() -> new ActorWorkload.WirePartitionRead("w", 0, ActorWorkload.PartitionReadOperation.FETCH, 17, -1, 20_000));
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
        assertThrows(IllegalArgumentException.class, () -> new ActorWorkload.WireProduce("w", 0, -1, "v", 20_000));
        assertThrows(IllegalArgumentException.class, () -> new ActorWorkload.WireProduce("w", 0, Short.MAX_VALUE + 1, "v", 20_000));
        assertThrows(IllegalArgumentException.class, () -> new ActorWorkload.WireListOffset("w", 0, -1, -1, 20_000));
    }
}
