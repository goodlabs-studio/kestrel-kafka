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
import java.util.Optional;
import java.util.OptionalLong;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionEvidenceException;
import studio.goodlabs.kafka.kestrel.domain.assertion.Evidence;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * #525 S23: a window that is read beside an independent log witness has one read receipt, the one every read has (keyed by its action, with the topic,
 * partition and offset of each record), and its agreement with the witness is a statement of the definition, never something the engine adds. The
 * request that names a witness requires that statement, so an authored experiment cannot omit the comparison and pass.
 */
class WindowAgreementJudgmentTest {
    private static final ReadIsolation U = ReadIsolation.READ_UNCOMMITTED;
    private static final TopicPartition P = new TopicPartition("t", 0);
    private static final ActionRef WINDOW = ActionRef.generated(2);

    private static ActorWorkload plan(ActorWorkload.Action window) {
        return new PlanBuilder().operations(List.of(new ActorWorkload.Open("w"), window, new ActorWorkload.Close("w"))).build("t",List.of(ActorWorkload.Actor.producer("w", 1)));
    }
    private static ActorWorkload named() { return plan(new ActorWorkload.ReadValuesWindow(0, U, 1000, "log")); }

    private static ActorReadOracle.Log agreement(String witness) { return new ActorReadOracle.Log(WINDOW, U, "t", 0, witness); }

    private static List<Assertion> stating(ActorReadOracle.Expected... reads) { return List.of(new ActorReadOracle(List.of(reads))); }

    @Test void aWindowThatNamesAWitnessIsRefusedWithoutTheComparisonTheRequestRequires() {
        var refusal = assertThrows(IllegalArgumentException.class, () -> OperationJudgment.require(named(), List.of()));
        assertTrue(refusal.getMessage().contains("no judgment"), refusal.getMessage());
        // an exact statement of values does not replace the comparison with the witness the request names
        var exact = new ActorReadOracle.Window(WINDOW, ActorReadReport.Kind.READ_WINDOW, U, "t", 0, List.of("a"));
        assertThrows(IllegalArgumentException.class, () -> OperationJudgment.require(named(), stating(exact)));
    }

    @Test void theComparisonMustNameTheWitnessOfTheRequest() {
        assertThrows(IllegalArgumentException.class, () -> OperationJudgment.require(named(), stating(agreement("other"))));
        OperationJudgment.require(named(), stating(agreement("log")));
    }

    @Test void aComparisonForAWindowThatNamesNoWitnessIsRefused() {
        var plain = plan(new ActorWorkload.ReadValuesWindow(0, U, 1000));
        assertThrows(IllegalArgumentException.class, () -> OperationJudgment.require(plain, stating(agreement("log"))));
    }

    @Test void twoWindowsCannotNameTheSameWitness() {
        var twice = new PlanBuilder().operations(List.of(new ActorWorkload.Open("w"),
                new ActorWorkload.ReadValuesWindow(0, U, 1000, "log"), new ActorWorkload.ReadValuesWindow(0, U, 1000, "log"), new ActorWorkload.Close("w"))).build("t",List.of(ActorWorkload.Actor.producer("w", 1)));
        var both = stating(agreement("log"), new ActorReadOracle.Log(ActionRef.generated(3), U, "t", 0, "log"));
        assertThrows(IllegalArgumentException.class, () -> OperationJudgment.require(twice, both));
    }

    private static StateSnapshot log(List<String> values, boolean complete) {
        var records = new ArrayList<StateValue.LogRecord>();
        for (var v : values) records.add(new StateValue.LogRecord(records.size(), null, v.getBytes(StandardCharsets.UTF_8)));
        return new StateSnapshot(new StateQuery.LogRead(P, 8, U), new StateAnswer.Present(new StateValue.LogValue(0, records.size(), records, complete)),
                OptionalLong.empty(), ConsistencyGuarantee.UNORDERED, "test");
    }

    private static ActorReadReport report(List<String> values) {
        var seen = new ArrayList<ActorReadReport.ObservedRecord>();
        for (var v : values) seen.add(new ActorReadReport.ObservedRecord("t", 0, seen.size(), null, v));
        return new ActorReadReport(List.of(new ActorReadReport.Read(ActionId.generated(2), ActorReadReport.Kind.READ_WINDOW, U, 1000, seen)));
    }

    private static Evidence evidence(List<String> client, List<String> witness, boolean complete) {
        return new Evidence(List.of(), Map.of("log", log(witness, complete)), Optional.of(report(client)));
    }

    @Test void theComparisonPassesWhenTheClientReadWhatTheCompleteWitnessHolds() {
        var oracle = new ActorReadOracle(List.of(agreement("log")));
        assertTrue(oracle.evaluate(evidence(List.of("a", "b"), List.of("a", "b"), true)).passed());
        assertEquals("log", oracle.witnesses().get(0).name());
    }

    @Test void theComparisonFailsWhenTheClientReadsWhatTheWitnessDoesNotHoldAndIsInvalidOnIncompleteEvidence() {
        var oracle = new ActorReadOracle(List.of(agreement("log")));
        assertFalse(oracle.evaluate(evidence(List.of("a"), List.of("a", "b"), true)).passed());
        assertFalse(oracle.evaluate(evidence(List.of("a", "b"), List.of("a"), true)).passed());
        assertThrows(AssertionEvidenceException.class, () -> oracle.evaluate(evidence(List.of("a"), List.of("a"), false)));
        // the receipt of the window is missing: the evidence is missing, not matching
        var silent = new Evidence(List.of(), Map.of("log", log(List.of("a"), true)),
                Optional.of(new ActorReadReport(List.of(new ActorReadReport.Read(ActionId.generated(3), ActorReadReport.Kind.READBACK, U, 0, List.of())))));
        assertThrows(AssertionEvidenceException.class, () -> oracle.evaluate(silent));
    }

    @Test void aReadOfAnotherPartitionOrTopicThanTheWitnessIsNotAgreement() {
        var oracle = new ActorReadOracle(List.of(agreement("log")));
        var stray = new Evidence(List.of(), Map.of("log", log(List.of("a"), true)), Optional.of(new ActorReadReport(List.of(new ActorReadReport.Read(ActionId.generated(2),
                ActorReadReport.Kind.READ_WINDOW, U, 1000, List.of(new ActorReadReport.ObservedRecord("t", 1, 0, null, "a")))))));
        assertFalse(oracle.evaluate(stray).passed());
    }

    /** The revisions whose definitions state the comparison are the ones the catalogue registers one revision on from the revision that left it to the engine. */
    private static final java.util.Set<String> STATED = java.util.Set.of("metadata.broker-directory-omission", "produce.acknowledgment-modes", "produce.delivery-timeout-outage",
            "produce.inflight-backend-disconnect", "produce.invalid-epoch-recovery", "produce.replica-shortfall-before-apply", "produce.spurious-unknown-topic",
            "produce.topic-authorization-isolation", "produce.two-topic-leader-move", "transaction.coordinator-restart-atomicity", "transaction.group-coordinator-move-atomicity",
            "transaction.leader-crash-atomicity", "transaction.unknown-producer-recovery");

    @Test void exactlyTheEntriesWhosePlansNameAWitnessAreTheOnesThatStateTheComparison() {
        var naming = new java.util.TreeSet<String>();
        for (var entry : Catalogue.list())
            if (entry.actorWorkload().map(p -> p.actions().stream().anyMatch(a -> a.action() instanceof ActorWorkload.ReadValuesWindow w && !w.logWitness().isEmpty())).orElse(false)) naming.add(entry.id());
        assertEquals(new java.util.TreeSet<>(STATED), naming);
    }

    @Test void everyWindowOfTheCatalogueThatNamesAWitnessStatesItsComparison() {
        int checked = 0;
        for (var entry : Catalogue.list()) {
            var plan = entry.actorWorkload();
            if (plan.isEmpty()) continue;
            for (var planned : plan.get().actions()) {
                if (!(planned.action() instanceof ActorWorkload.ReadValuesWindow w) || w.logWitness().isEmpty()) continue;
                checked++;
                var stated = entry.scenario().assertions().stream().filter(a -> a instanceof ActorReadOracle).map(a -> (ActorReadOracle) a)
                        .flatMap(o -> o.reads().stream()).filter(r -> r.action().id().equals(planned.id())).toList();
                assertEquals(1, stated.size(), entry.id() + " " + planned.id());
                assertTrue(stated.get(0) instanceof ActorReadOracle.Log log && log.witness().equals(w.logWitness()), entry.id() + " " + planned.id());
            }
        }
        assertTrue(checked > 0);
    }
}
