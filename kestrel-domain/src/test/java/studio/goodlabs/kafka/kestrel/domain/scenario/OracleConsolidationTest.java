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
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariant;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariantOracle;
import org.junit.jupiter.api.Tag;

/**
 * The conditional oracle consolidation (#525, S19): the specialised oracles whose facts the generic state invariants state, each proved equivalent by
 * {@code StateInvariantEquivalenceTest} in S18, are replaced by those invariants in the catalogue, and the revisions that stated them are replaced by
 * the revisions that state them generically. What was kept, and why, is in the design record, not here.
 */
@Tag("slice:S19")
class OracleConsolidationTest {

    private static final String ASSERTIONS = "studio.goodlabs.kafka.kestrel.domain.assertion.";

    /** The specialised oracles that no longer exist: their facts are {@link StateInvariant} kinds. */
    private static final List<String> RETIRED_ORACLES = List.of("CoordinatorMovedOracle", "CoordinatorPlacementOracle", "TransactionPlacementOracle",
            "TransactionClosedOracle", "GroupMembershipOracle");

    /** Every catalogue family that stated one of those facts with a specialised oracle, at the revision that did and at the one that states it generically. */
    private static final Map<String, String[]> CONSOLIDATED = new TreeMap<>(Map.ofEntries(
            Map.entry("consumer.coordinator-move-join", new String[] {"3", "5"}),
            Map.entry("consumer.coordinator-move-sync", new String[] {"3", "5"}),
            Map.entry("consumer.coordinator-move-leave", new String[] {"3", "5"}),
            Map.entry("consumer.classic-wire-lifecycle", new String[] {"3", "5"}),
            Map.entry("consumer.group-authorization-retained", new String[] {"3", "5"}),
            Map.entry("consumer.applied-commit-timeout-retained", new String[] {"3", "5"}),
            Map.entry("consumer.static-member-intervention", new String[] {"2", "4"}),
            Map.entry("consumer.commit-coordinator-loading", new String[] {"2", "4"}),
            Map.entry("consumer.membership-errors-then-move", new String[] {"2", "4"}),
            Map.entry("transaction.coordinator-discovery", new String[] {"2", "4"}),
            Map.entry("consumer.mixed-coordinator-discovery", new String[] {"3", "5"}),
            Map.entry("coordinator.ordered-directory-batches", new String[] {"1", "3"}),
            Map.entry("consumer.group-capacity-retained", new String[] {"2", "5"}),
            Map.entry("consumer.late-join-after-removal", new String[] {"2", "5"}),
            Map.entry("consumer.retired-generation-late-heartbeat", new String[] {"2", "5"}),
            Map.entry("transaction.leader-crash-atomicity", new String[] {"3", "9"}),
            Map.entry("transaction.coordinator-restart-atomicity", new String[] {"3", "7"}),
            Map.entry("transaction.coordinator-restart-abort", new String[] {"4", "6"}),
            Map.entry("consumer.duplicate-static-fencing", new String[] {"2", "5"}),
            Map.entry("consumer.coordinator-outage-expiry", new String[] {"2", "4"})));

    @Test
    void theSpecialisedOraclesTheGenericInvariantsReplaceAreGone() {
        for (var name : RETIRED_ORACLES) {
            assertThrows(ClassNotFoundException.class, () -> Class.forName(ASSERTIONS + name), name + " is replaced by a state invariant");
        }
    }

    @Test
    void theRevisionsThatStatedThemSpecialisedAreRetiredAndTheirSuccessorsAreRegistered() {
        CONSOLIDATED.forEach((id, revisions) -> {
            assertFalse(Catalogue.contains(id, revisions[0]), id + "@" + revisions[0] + " is retired");
            assertThrows(IllegalArgumentException.class, () -> Catalogue.instantiate(id, revisions[0], Map.of()), id + "@" + revisions[0]);
            assertTrue(Catalogue.contains(id, revisions[1]), id + "@" + revisions[1]);
        });
    }

    /**
     * Every assertion of every consolidated revision, as the revision it replaces declared it (recorded from the predecessor before the change): its
     * position, its name, the witnesses it takes and the backend capabilities it requires, one tab-separated line each. The successor declares the same,
     * so a consumer's results, the witnesses a run takes and what a backend must advertise are unchanged.
     */
    @Test
    void everyAssertionOfAConsolidatedRevisionKeepsItsPositionNameWitnessesAndRequiredCapabilities() throws Exception {
        List<String> recorded;
        try (var in = OracleConsolidationTest.class.getResourceAsStream("/oracle-consolidation/assertions-before.tsv")) {
            recorded = new String(in.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8).lines().toList();
        }
        List<String> now = new java.util.ArrayList<>();
        for (var id : CONSOLIDATED.keySet()) {
            var entry = Catalogue.instantiate(id, CONSOLIDATED.get(id)[1], Map.of());
            int index = 0;
            for (var a : entry.scenario().assertions()) {
                // the statement of what each client operation must answer (S21) is a later addition that the predecessors could not have recorded
                if (a instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle) continue;
                // the comparison of a window with the log witness it names (S23) is a later addition that the predecessors could not have recorded
                if (a instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadOracle o && o.reads().stream().allMatch(r -> r instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadOracle.Log)) continue;
                var evidence = a instanceof studio.goodlabs.kafka.kestrel.domain.assertion.EvidenceAssertion e ? e : null;
                String witnesses = evidence == null ? "-" : evidence.witnesses().stream().map(r -> r.name() + ":" + r.kind() + ":" + r.minimum())
                        .collect(java.util.stream.Collectors.joining(","));
                String needs = evidence == null ? "-" : evidence.requires().stream().map(r -> String.valueOf(r.id().value())).sorted()
                        .collect(java.util.stream.Collectors.joining(","));
                now.add(id + "\t" + (index++) + "\t" + stable(a.name()) + "\t" + witnesses + "\t" + needs);
            }
        }
        var missing = new TreeSet<>(recorded);
        missing.removeAll(now);
        var added = new TreeSet<>(now);
        added.removeAll(recorded);
        assertEquals(Set.of(), missing, "declared before and not now");
        assertEquals(Set.of(), added, "declared now and not before");
        assertEquals(recorded.size(), now.size());
    }

    /** The name of a group traffic oracle prints a set of error codes in the iteration order of the JVM; the obligation, not the spelling, is what is compared. */
    private static String stable(String name) {
        return name.contains("Expected[") ? name.substring(0, name.indexOf(" [Expected[")) + " [...]" : name;
    }

    @Test
    void exactlyTheRegisteredRevisionsThatStateAPlacementMovementClosureOrMembershipFactDoSoWithAGenericInvariant() {
        Set<String> stating = new TreeSet<>();
        for (var entry : Catalogue.list()) {
            boolean states = entry.scenario().assertions().stream().filter(StateInvariantOracle.class::isInstance).map(StateInvariantOracle.class::cast)
                    .flatMap(o -> o.invariants().stream()).anyMatch(i -> i instanceof StateInvariant.CoordinatorIs || i instanceof StateInvariant.CoordinatorChanged
                            || i instanceof StateInvariant.TransactionResolved || i instanceof StateInvariant.GroupMembers);
            if (states) stating.add(entry.id() + "@" + entry.revision());
        }
        Set<String> expected = new TreeSet<>();
        CONSOLIDATED.forEach((id, revisions) -> expected.add(id + "@" + revisions[1]));
        assertEquals(expected, stating);
    }
}
