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
 * The semantic audit of the operation vocabulary (#525, S21; review of the second tranche): every component of every record of the typed actor plan, nested
 * request types included, is classified by what it means and not by how it is named, in {@code operation-vocabulary.tsv}. A field is an actual operation
 * input, an execution bound (a deadline, an observation duration, a retry budget), a coordination requirement (a reference to an earlier action, a stop
 * condition, a wait), actor configuration, or a behavioural expectation (contents, visibility, cardinality, absence, outcome, recovery), which does not belong
 * to a request. A row whose name contains {@code #} is an expectation that the action carries without a field of its own: its admission or its executor
 * judges it.
 *
 * <p>The file is a reviewed inventory, not a derived one: a component added to the vocabulary without a row fails this test, and so does a row for a
 * component that no longer exists, so a new request cannot slip in an expectation by a name the regular expression of {@link RequestHoldsNoExpectationTest}
 * does not know. The expectation rows are the families still to be separated; they can only shrink.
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
        rows.removeIf(r -> r.contains("#"));
        var vocabulary = vocabulary();
        var unclassified = new TreeSet<>(vocabulary);
        unclassified.removeAll(rows);
        assertEquals(Set.of(), unclassified, "classify each new component in operation-vocabulary.tsv (input, bound, coordination, actor configuration or expectation)");
        var stale = new TreeSet<>(rows);
        stale.removeAll(vocabulary);
        assertEquals(Set.of(), stale, "a row for a component that no longer exists: remove it");
    }

    @Test void everyActionLevelExpectationNamesAnActionOfTheVocabulary() throws IOException {
        var actions = new TreeSet<String>();
        for (var type : ActorWorkload.class.getDeclaredClasses()) if (type.isRecord() && ActorWorkload.Action.class.isAssignableFrom(type)) actions.add(type.getSimpleName());
        for (var row : inventory().entrySet()) {
            if (!row.getKey().contains("#")) continue;
            assertTrue(actions.contains(row.getKey().substring(0, row.getKey().indexOf('#'))), "an action-level row names an action: " + row.getKey());
            assertEquals(Kind.EXPECTATION, row.getValue(), "an action-level row states an expectation the action carries: " + row.getKey());
        }
    }

    /** The regular expression of {@link RequestHoldsNoExpectationTest} is a supplementary check: whatever it flags must also be an expectation here, never silently classified as an input. */
    @Test void whatTheNameBasedCheckFlagsIsClassifiedAnExpectationHere() throws IOException {
        var misfiled = new TreeSet<String>();
        for (var entry : inventory().entrySet()) {
            if (entry.getKey().contains("#")) continue;
            var component = entry.getKey().substring(entry.getKey().indexOf('.') + 1);
            if (RequestHoldsNoExpectationTest.STATES_AN_ANSWER.matcher(component).matches() && entry.getValue() != Kind.EXPECTATION) misfiled.add(entry.getKey());
        }
        assertEquals(Set.of(), misfiled, "a field whose name states an answer is classified as something else: say why in the vocabulary, or separate it");
    }

    @Test void theExpectationsStillInTheVocabularyAreExactlyTheOnesRecorded() throws IOException {
        var expectations = new TreeSet<String>();
        inventory().forEach((k, v) -> { if (v == Kind.EXPECTATION) expectations.add(k.contains("#") ? k.substring(0, k.indexOf('#')) : k.substring(0, k.indexOf('.'))); });
        assertEquals(EXPECTATION_CARRIERS, expectations,
                "an action or request type that still carries an expectation: separate it (and remove it from this list and from the vocabulary), never add one");
    }

    /** The types that still carry an expectation, as the inventory classifies them: a list that can only shrink. */
    static final Set<String> EXPECTATION_CARRIERS = new TreeSet<>(Set.of(
            "PollRecords", "OffsetValue", "PollNative", "TopicOffsetValue", "PollTopicRecords", "ExternalFinish", "AwaitRawProduce", "Assignment", "AwaitAssignment",
            "AwaitValues", "CheckRevocations", "Readback", "TopicRead", "ReadValuesWindow", "ResolveTransaction", "NativeTimedProduce", "AwaitTransactionInit",
            "StableOffsetFetch", "ProcessOne", "FinalizedFeature", "ProduceKeyed", "WireAcksProduce", "AwaitAcks", "NoAcks", "NoCommittedRecords",
            "StageTransactionalOffset", "MetadataPipeline"));
}
