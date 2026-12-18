// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.lang.reflect.RecordComponent;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import org.junit.jupiter.api.Test;

/**
 * The semantic audit of the operation vocabulary: every component of every record of the typed actor plan, nested
 * request types included, is classified by what it means and not by how it is named, in {@code operation-vocabulary.tsv}. A field is an actual operation
 * input, an execution bound (a deadline, an observation duration, a retry budget), a coordination requirement (a reference to an earlier action, a stop
 * condition, a wait), actor configuration, or a behavioural expectation (contents, visibility, cardinality, absence, outcome, recovery), which does not belong
 * to a request.
 *
 * <p>The file is a reviewed inventory, not a derived one: every new component needs a semantic classification, and stale rows are refused.
 * No component may be classified as an expectation. Names themselves do not establish a component's meaning.
 */
class OperationVocabularyClassificationTest {
    enum Kind { INPUT, BOUND, COORDINATION, ACTOR_CONFIG, EXPECTATION }

    private static Map<String, Kind> inventory() throws IOException {
        var rows = new TreeMap<String, Kind>();
        try (var in = OperationVocabularyClassificationTest.class.getResourceAsStream("/operation-vocabulary.tsv")) {
            for (var line : new String(in.readAllBytes(), StandardCharsets.UTF_8).split("\n")) {
                if (line.isBlank()) continue;
                var cells = line.split("\t", -1);
                assertEquals(3, cells.length, "a row is: component, kind, reason: " + line);
                assertTrue(rows.put(cells[0], Kind.valueOf(cells[1])) == null, "a component is classified once: " + cells[0]);
                if (cells[1].equals("EXPECTATION") || cells[1].equals("COORDINATION")) assertTrue(!cells[2].isBlank(), "a classification that is not plain states why: " + cells[0]);
            }
        }
        return rows;
    }

    private static Set<String> vocabulary() {
        var found = new TreeSet<String>();
        for (RecordComponent c : ActorWorkload.class.getRecordComponents()) found.add("ActorWorkload." + c.getName());
        for (var type : ActorWorkload.class.getDeclaredClasses()) {
            if (!type.isRecord()) continue;
            for (RecordComponent c : type.getRecordComponents()) found.add(type.getSimpleName() + "." + c.getName());
        }
        return found;
    }

    @Test void everyComponentOfTheVocabularyIsClassifiedAndNoRowIsStale() throws IOException {
        var rows = new TreeSet<>(inventory().keySet());
        var vocabulary = vocabulary();
        var unclassified = new TreeSet<>(vocabulary);
        unclassified.removeAll(rows);
        assertEquals(Set.of(), unclassified, "classify each new component in operation-vocabulary.tsv (input, bound, coordination, actor configuration or expectation)");
        var stale = new TreeSet<>(rows);
        stale.removeAll(vocabulary);
        assertEquals(Set.of(), stale, "a row for a component that no longer exists: remove it");
    }

    @Test void noRequestVocabularyCarriesAnExpectation() throws IOException {
        var expectations = new TreeSet<String>();
        inventory().forEach((k, v) -> { if (v == Kind.EXPECTATION) expectations.add(k); });
        assertEquals(Set.of(), expectations,
                "an action or request type carries an expectation: state it in the definition assertion instead");
    }
}
