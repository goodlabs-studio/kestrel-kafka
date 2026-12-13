// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.RequestObservedAssertion;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;

/**
 * The one mandatory-judgment contract ({@link OperationJudgment}; #455, #525 S21): every verdict-bearing operation of every family is judged by exactly one
 * statement of what its observation must show, or explicitly observed only. The negative controls run against the catalogue's own definitions for every
 * family, so a family that the contract forgets is a family a catalogue entry can omit: a missing statement, a second statement, a statement that names
 * an action that is no operation of its family and an observed-only statement for an action that needs none are each refused.
 */
class OperationJudgmentTest {
    private static Scenario with(Scenario s, List<Assertion> assertions) {
        return new Scenario(s.name(), s.cluster(), s.requirements(), s.steps(), assertions, s.deadline(), s.compatibility(), s.variants(), s.premises(), s.resolvedFrom());
    }

    private static PortableScenario build(Scenario scenario, ActorWorkload plan) { return new PortableScenario(scenario, new WorkloadContract.ActorPlan(plan)); }

    private static Assertion substitute() { return new RequestObservedAssertion(Optional.empty(), 1); }

    /** The inventory: every kind of operation of the plan vocabulary has a recorded decision, and an operation a family declares is recorded as verdict-bearing. */
    private static Map<String, String> inventory() throws IOException {
        var rows = new TreeMap<String, String>();
        try (var in = OperationJudgmentTest.class.getResourceAsStream("/operation-judgment.tsv")) {
            for (var line : new String(in.readAllBytes(), StandardCharsets.UTF_8).split("\n")) {
                if (line.isBlank()) continue;
                var cells = line.split("\t", -1);
                assertEquals(3, cells.length, line);
                assertTrue(Set.of("VERDICT_BEARING", "JUDGED_ELSEWHERE", "PENDING_SEPARATION", "NOT_VERDICT_BEARING").contains(cells[1]), line);
                assertTrue(!cells[2].isBlank(), "a decision states why: " + cells[0]);
                assertTrue(rows.put(cells[0], cells[1]) == null, cells[0]);
            }
        }
        return rows;
    }

    @Test void everyKindOfOperationHasARecordedJudgmentDecisionAndNoRowIsStale() throws IOException {
        var kinds = new TreeSet<String>();
        for (var type : ActorWorkload.class.getDeclaredClasses()) if (type.isRecord() && ActorWorkload.Action.class.isAssignableFrom(type)) kinds.add(type.getSimpleName());
        var rows = inventory();
        var unrecorded = new TreeSet<>(kinds);
        unrecorded.removeAll(rows.keySet());
        assertEquals(Set.of(), unrecorded, "decide, in operation-judgment.tsv, whether a new operation is verdict-bearing (and add its family to JudgmentFamilies) or why it is not");
        var stale = new TreeSet<>(rows.keySet());
        stale.removeAll(kinds);
        assertEquals(Set.of(), stale);
    }

    @Test void everyOperationAFamilyDeclaresIsRecordedAsVerdictBearing() throws IOException {
        var rows = inventory();
        var wrong = new TreeSet<String>();
        for (var entry : Catalogue.list()) {
            if (entry.actorWorkload().isEmpty()) continue;
            for (var planned : entry.actorWorkload().get().actions())
                if (OperationJudgment.verdictBearing(planned.action()) && !"VERDICT_BEARING".equals(rows.get(planned.action().getClass().getSimpleName()))) wrong.add(planned.action().getClass().getSimpleName());
        }
        assertEquals(Set.of(), wrong, "a family declares an operation that the inventory does not call verdict-bearing");
    }

    @Test void theOperationsThatPendSeparationAreExactlyTheExpectationCarriersOfTheVocabulary() throws IOException {
        var pending = new TreeSet<String>();
        inventory().forEach((k, v) -> { if (v.equals("PENDING_SEPARATION")) pending.add(k); });
        var carriers = new TreeSet<>(OperationVocabularyClassificationTest.EXPECTATION_CARRIERS);
        // the keyed and wire-acknowledgment requests and the overlapping init are judged by their own families already; the rest wait for their separation
        carriers.removeAll(Set.of("OffsetValue", "TopicOffsetValue", "Assignment", "ProduceKeyed", "WireAcksProduce", "AwaitTransactionInit", "ResolveTransaction", "MetadataPipeline"));
        assertEquals(carriers, pending);
    }

    /** The entries of the catalogue that declare an operation of a family, at most a few per family. */
    private static List<Catalogue.Entry> declaring(OperationJudgment.Family family) {
        var found = new ArrayList<Catalogue.Entry>();
        for (var entry : Catalogue.list()) {
            if (entry.actorWorkload().isEmpty()) continue;
            if (entry.actorWorkload().get().actions().stream().anyMatch(p -> family.declares(p.action()))) found.add(entry);
        }
        return found;
    }

    @Test void aDefinitionThatDeclaresAnOperationButStatesNoJudgmentOfItIsRefusedInEveryFamily() {
        int families = 0;
        for (var family : OperationJudgment.families()) {
            var entries = declaring(family);
            assertTrue(!entries.isEmpty(), "no catalogue entry declares a " + family.label() + ": the family is untested");
            assertTrue(entries.stream().anyMatch(en -> !family.statements(en.scenario().assertions()).isEmpty()), family.label() + ": no entry states it with a family statement");
            for (var entry : entries) {
                var plan = entry.actorWorkload().orElseThrow();
                var statements = family.statements(entry.scenario().assertions());
                if (statements.isEmpty()) continue; // judged as observed only: observingOnlyIsExplicitAndOmissionIsNeverItsMeaning removes that statement
                var sources = new HashSet<Assertion>();
                for (var s : statements) sources.add(s.source());
                var kept = new ArrayList<Assertion>();
                for (var a : entry.scenario().assertions()) {
                    if (sources.contains(a)) {
                        // keep the statements of other families that share the assertion (an action answer statement may also state an observed-only operation)
                        continue;
                    }
                    kept.add(a);
                }
                if (kept.isEmpty()) kept.add(substitute());
                var stripped = with(entry.scenario(), kept);
                var e = assertThrows(IllegalArgumentException.class, () -> build(stripped, plan), entry.id() + " without the statements of its " + family.label());
                assertTrue(e.getMessage().contains("states no judgment") || e.getMessage().contains("two assertions") || e.getMessage().contains("no operation"), e.getMessage());
            }
            families++;
        }
        assertEquals(OperationJudgment.families().size(), families);
    }

    @Test void aSecondStatementForAnOperationThatIsAlreadyJudgedIsRefused() {
        for (var family : OperationJudgment.families()) {
            if (!family.observedAllowed()) continue;
            var entry = declaring(family).get(0);
            var plan = entry.actorWorkload().orElseThrow();
            var judged = family.statements(entry.scenario().assertions()).stream().findFirst().orElseThrow();
            var extra = new ArrayList<>(entry.scenario().assertions());
            extra.add(new ActionAnswerOracle(List.of(new ActionAnswerOracle.Observed(judged.action()))));
            var e = assertThrows(IllegalArgumentException.class, () -> build(with(entry.scenario(), extra), plan), entry.id() + " " + family.label());
            assertTrue(e.getMessage().contains("two assertions"), e.getMessage());
        }
    }

    @Test void anObservedOnlyStatementForAnActionThatHasNoResultToJudgeIsRefused() {
        var entry = Catalogue.instantiate("consumer.group-capacity-retained", "5", Map.of());
        var plan = entry.actorWorkload().orElseThrow();
        var close = plan.actions().stream().filter(p -> p.action() instanceof ActorWorkload.Close).findFirst().orElseThrow();
        var extra = new ArrayList<>(entry.scenario().assertions());
        extra.add(new ActionAnswerOracle(List.of(new ActionAnswerOracle.Observed(new ActionRef(close.id())))));
        var e = assertThrows(IllegalArgumentException.class, () -> build(with(entry.scenario(), extra), plan));
        assertTrue(e.getMessage().contains("no operation that has a result to judge"), e.getMessage());
    }

    @Test void observingOnlyIsExplicitAndOmissionIsNeverItsMeaning() {
        // the group-capacity recipe states that binding its two connections is observed only; without that statement the plan is refused, not read as unrestricted
        var entry = Catalogue.instantiate("consumer.group-capacity-retained", "5", Map.of());
        var plan = entry.actorWorkload().orElseThrow();
        assertTrue(entry.scenario().assertions().stream().anyMatch(ActionAnswerOracle.class::isInstance), "the recipe states its observed-only operations");
        build(entry.scenario(), plan);
        var omitted = new ArrayList<Assertion>();
        for (var a : entry.scenario().assertions()) if (!(a instanceof ActionAnswerOracle)) omitted.add(a);
        var e = assertThrows(IllegalArgumentException.class, () -> build(with(entry.scenario(), omitted), plan));
        assertTrue(e.getMessage().contains("group coordinator binding") && e.getMessage().contains("observed only"), e.getMessage());
    }

    @Test void aFamilyWithItsOwnUnrestrictedFormRefusesTheObservedOnlyStatement() {
        var family = OperationJudgment.families().get(0);
        assertEquals("exact-wire request", family.label());
        assertTrue(!family.observedAllowed(), "an exact-wire request states Match.ANY, which also names the error codes it accepts");
        var entry = declaring(family).get(0);
        var plan = entry.actorWorkload().orElseThrow();
        var wire = family.statements(entry.scenario().assertions()).get(0);
        var plainWire = new ArrayList<Assertion>();
        for (var a : entry.scenario().assertions()) if (a != wire.source()) plainWire.add(a);
        plainWire.add(new ActionAnswerOracle(List.of(new ActionAnswerOracle.Observed(wire.action()))));
        var e = assertThrows(IllegalArgumentException.class, () -> build(with(entry.scenario(), plainWire), plan));
        assertTrue(e.getMessage().contains("explicit unrestricted form") || e.getMessage().contains("states no judgment"), e.getMessage());
    }

    /**
     * Observation only waives the verdict and never the receipt: for every family that admits it, the admission of the completion refuses a plan whose operation
     * reported nothing, whatever the definition declares (the declaration is the Observed statement, which no admission reads).
     */
    @Test void observingOnlyNeverWaivesTheReceiptOfAnOperation() {
        var actor = "w";
        var actions = new java.util.LinkedHashMap<studio.goodlabs.kafka.kestrel.domain.identity.ActionId, ActorWorkload.Action>();
        var lookup = new ActorWorkload.LookupCoordinator(actor, studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKind.GROUP, 3, List.of("g"), false, 1000);
        actions.put(studio.goodlabs.kafka.kestrel.domain.identity.ActionId.legacy(1), lookup);
        assertThrows(IllegalArgumentException.class, () -> ActorReceiptFamilies.coordinator(actions, List.of(), List.of()), "a coordinator lookup with no receipt");
        var offsets = new java.util.LinkedHashMap<studio.goodlabs.kafka.kestrel.domain.identity.ActionId, ActorWorkload.Action>();
        offsets.put(studio.goodlabs.kafka.kestrel.domain.identity.ActionId.legacy(1), new ActorWorkload.PartitionedOffsetFetch(actor, List.of(0), 1000));
        assertThrows(IllegalArgumentException.class, () -> ActorReceiptFamilies.partitionedOffsets(offsets, List.of()), "a partitioned offset request with no receipt");
        var batch = new java.util.LinkedHashMap<studio.goodlabs.kafka.kestrel.domain.identity.ActionId, ActorWorkload.Action>();
        batch.put(studio.goodlabs.kafka.kestrel.domain.identity.ActionId.legacy(1), new ActorWorkload.BatchOffsetFetch(actor, 0, List.of("g"), 1000));
        assertThrows(IllegalArgumentException.class, () -> ActorReceiptFamilies.batchOffsets(batch, List.of()), "a batched offset fetch with no receipt");
        var sends = new java.util.LinkedHashMap<studio.goodlabs.kafka.kestrel.domain.identity.ActionId, ActorWorkload.Action>();
        sends.put(studio.goodlabs.kafka.kestrel.domain.identity.ActionId.legacy(1), new ActorWorkload.Produce(actor, List.of(new ActorWorkload.Record(new ActorWorkload.Fixed(0), "v"))));
        assertThrows(IllegalArgumentException.class, () -> ClientOperationAdmission.validate("t", sends, List.of(), List.of()), "a send with no receipt");
        var protocol = new java.util.LinkedHashMap<studio.goodlabs.kafka.kestrel.domain.identity.ActionId, ActorWorkload.Action>();
        protocol.put(studio.goodlabs.kafka.kestrel.domain.identity.ActionId.legacy(1), new ActorWorkload.WireMetadata(actor, "t", 12, 1000));
        assertThrows(IllegalArgumentException.class, () -> ProtocolExchangeAdmission.validate(protocol, Optional.empty()), "an exact Metadata request with no receipt");
        var attempt = new java.util.LinkedHashMap<studio.goodlabs.kafka.kestrel.domain.identity.ActionId, ActorWorkload.Action>();
        attempt.put(studio.goodlabs.kafka.kestrel.domain.identity.ActionId.legacy(1), new ActorWorkload.ProduceAttempt(actor, new ActorWorkload.Record(new ActorWorkload.Fixed(0), "v"), 1000, 0));
        assertThrows(IllegalArgumentException.class, () -> ProducerOutcomeAdmission.validate("t", attempt, Optional.empty(), List.of()), "a Produce attempt with no receipt");
    }

    @Test void everyFamilyStatesExplicitlyWhetherItMayBeObservedOnly() {
        // observedAllowed has no default: the families that bespoke oracles judge cannot be waived, and the receipt-enforced ones can
        var allowed = new TreeSet<String>();
        for (var family : OperationJudgment.families()) if (family.observedAllowed()) allowed.add(family.label());
        assertEquals(new TreeSet<>(Set.of("operation with an answer", "client operation (a send or a transaction transition)", "partitioned offset request", "coordinator lookup",
                "coordinator InitProducerID", "group coordinator binding", "batched offset fetch")), allowed);
    }
}
