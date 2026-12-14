// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.CountOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.EvidenceAssertion;

/**
 * The partition request window oracle is replaced by the generic count scoped to a partition and bounded by a range (#525, S19b). The revisions that
 * stated it are registered one revision on and the earlier ones are retired; each assertion of each such revision keeps its position, the witnesses it
 * reads and the capabilities it requires, as the predecessor declared them (recorded before the change), and differs only in its name, which now says
 * what the generic count says.
 */
class PartitionCountConsolidationTest {

    private static final String ASSERTIONS = "studio.goodlabs.kafka.kestrel.domain.assertion.";

    /** Every family that stated a partition request window, at the revision that did and at the one that states the generic count. */
    private static final Map<String, String[]> CONSOLIDATED = new TreeMap<>(Map.of(
            "fetch.abandoned-native-poll", new String[] {"3", "4"},
            "produce.after-append-replica-shortfall", new String[] {"6", "7"},
            "produce.duplicate-sequence-relay", new String[] {"4", "5"},
            "produce.held-head-pipeline", new String[] {"5", "6"},
            "produce.invalid-epoch-recovery", new String[] {"4", "6"},
            "produce.leader-outage-bootstrap-up", new String[] {"3", "4"},
            "produce.mixed-topic-outcomes", new String[] {"2", "3"},
            "transaction.competing-producer-fencing", new String[] {"6", "7"}));

    /**
     * The count that replaces each partition request window, by family and position, with the claim its predecessor made (its name was
     * {@code API <api> on <partition> count in [minimum,maximum]}): the same API, partition, window and bounds, stated by the vocabulary of a count.
     */
    private static final Map<String, String> RENAMED = Map.ofEntries(
            Map.entry("fetch.abandoned-native-poll\t0", "request count of API 1 on orders-0 is at least 1 after before through parked"),
            Map.entry("fetch.abandoned-native-poll\t1", "request count of API 1 on orders-0 is at least 1 after released through final"),
            Map.entry("produce.after-append-replica-shortfall\t4", "request count of API 0 on orders-0 is exactly 1 after before-raw through after-raw"),
            Map.entry("produce.duplicate-sequence-relay\t3", "request count of API 0 on orders-0 is exactly 1 after before-raw through after-raw"),
            Map.entry("produce.duplicate-sequence-relay\t4", "request count of API 0 on orders-0 is exactly 1 after after-raw through after-native"),
            Map.entry("produce.held-head-pipeline\t2", "request count of API 0 on orders-0 is between 1 and 5 after warm through final"),
            Map.entry("produce.invalid-epoch-recovery\t1", "request count of API 0 on orders-0 is between 1 and 4 after before through rejected"),
            Map.entry("produce.leader-outage-bootstrap-up\t1", "request count of API 0 on orders-0 is exactly 0 after before-outage through after-outage"),
            Map.entry("produce.mixed-topic-outcomes\t2", "request count of API 0 on orders-0 is exactly 1 after before through final"),
            Map.entry("transaction.competing-producer-fencing\t0", "request count of API 0 on orders-0 is at most 3 after taken-over through rejected"));

    @Test
    void theSpecialisedOracleIsGone() {
        assertThrows(ClassNotFoundException.class, () -> Class.forName(ASSERTIONS + "PartitionRequestWindowOracle"));
        assertThrows(ClassNotFoundException.class, () -> Class.forName(ASSERTIONS + "NeverObservedOracle"));
    }

    @Test
    void theRevisionsThatStatedItAreRetiredAndTheirSuccessorsAreRegistered() {
        CONSOLIDATED.forEach((id, revisions) -> {
            assertFalse(Catalogue.contains(id, revisions[0]), id + "@" + revisions[0] + " is retired");
            assertThrows(IllegalArgumentException.class, () -> Catalogue.instantiate(id, revisions[0], Map.of()), id + "@" + revisions[0]);
            assertTrue(Catalogue.contains(id, revisions[1]), id + "@" + revisions[1]);
        });
    }

    @Test
    void exactlyTheRegisteredRevisionsThatCountTheRequestsOfAPartitionDoSoWithTheScopedCount() {
        Set<String> stating = new TreeSet<>();
        for (var entry : Catalogue.list()) {
            if (entry.scenario().assertions().stream().anyMatch(a -> a instanceof CountOracle c && c.partition().isPresent())) stating.add(entry.id() + "@" + entry.revision());
        }
        Set<String> expected = new TreeSet<>();
        CONSOLIDATED.forEach((id, revisions) -> expected.add(id + "@" + revisions[1]));
        assertEquals(expected, stating);
    }

    @Test
    void everyAssertionOfAConsolidatedRevisionKeepsItsPositionWitnessesAndRequiredCapabilitiesAndOnlyTheCountedOnesAreRenamed() throws Exception {
        List<String> recorded;
        try (var in = PartitionCountConsolidationTest.class.getResourceAsStream("/count-generalisation/catalogue-before.tsv")) {
            recorded = new String(in.readAllBytes(), StandardCharsets.UTF_8).lines().toList();
        }
        List<String> now = new ArrayList<>();
        for (var id : CONSOLIDATED.keySet()) {
            var entry = Catalogue.instantiate(id, CONSOLIDATED.get(id)[1], Map.of());
            int index = 0;
            for (var a : entry.scenario().assertions()) {
                if (a instanceof ActionAnswerOracle) continue;
                // the comparison of a window with the log witness it names (S23) is a later addition that the predecessors could not have recorded
                if (a instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadOracle o && o.reads().stream().allMatch(r -> r instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadOracle.Log)) continue;
                var evidence = a instanceof EvidenceAssertion e ? e : null;
                String witnesses = evidence == null ? "-" : evidence.witnesses().stream().map(r -> r.name() + ":" + r.kind() + ":" + r.minimum()).collect(Collectors.joining(","));
                String needs = evidence == null ? "-" : evidence.requires().stream().map(r -> String.valueOf(r.id().value())).sorted().collect(Collectors.joining(","));
                now.add(id + "\t" + (index++) + "\t" + a.name() + "\t" + witnesses + "\t" + needs);
            }
        }
        List<String> before = new ArrayList<>();
        for (var line : recorded) {
            var f = line.split("\t", -1);
            assertEquals(CONSOLIDATED.get(f[0])[0], f[1], "recorded at the predecessor revision");
            String name = f[3];
            if (name.startsWith("API ")) {
                // the predecessor's claim, read back: API, partition and bounds are the ones the count states
                var claim = java.util.regex.Pattern.compile("API (\\d+) on (\\S+) count in \\[(\\d+),(\\d+)\\]").matcher(name);
                assertTrue(claim.matches(), name);
                String renamed = RENAMED.get(f[0] + "\t" + f[2]);
                assertTrue(renamed.contains("count of API " + claim.group(1) + " on " + claim.group(2) + " "), renamed + " states " + name);
                name = renamed;
            }
            before.add(f[0] + "\t" + f[2] + "\t" + name + "\t" + f[4] + "\t" + f[5]);
        }
        assertEquals(before, now);
    }
}
