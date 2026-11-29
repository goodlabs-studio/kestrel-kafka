// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.conformance;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.conformance.RunRecord.FaultEvidence;
import studio.goodlabs.kafka.kestrel.conformance.RunRecord.Outcome;
import studio.goodlabs.kafka.kestrel.conformance.RunRecord.Provenance;
import studio.goodlabs.kafka.kestrel.conformance.RunRecord.Role;

/** The comparison table of ADR-0009, row by row. Nothing here needs Docker. */
class ComparisonTest {

    private static final Set<String> INVARIANTS = Set.of("acked", "readable");
    private static final Comparison.Contract CONTRACT =
            new Comparison.Contract(INVARIANTS, Map.of("acked", "3", "readable", "a,b,c"));
    private static final Map<String, String> CONFIG = Map.of("acks", "all", "enable.idempotence", "true");

    private static Provenance provenance(String backend, String release) {
        return new Provenance("0.1.0", backend, "1", release, "profile", "kafka-clients", "3.9.0", CONFIG);
    }

    private static RunRecord run(Role role, Outcome outcome, FaultEvidence fault, String mechanism, Map<String, String> observed) {
        return new RunRecord(role, provenance(role == Role.REFERENCE ? "apache-kafka" : "kfake", "3.9.0"),
                "produce.acked-durable", "default", outcome, true, fault, mechanism, observed);
    }

    private static RunRecord reference(Outcome outcome) {
        return run(Role.REFERENCE, outcome, FaultEvidence.NOT_REQUIRED, "none", Map.of("acked", "3", "readable", "a,b,c"));
    }

    private static RunRecord subject(Outcome outcome) {
        return run(Role.SUBJECT, outcome, FaultEvidence.NOT_REQUIRED, "none", Map.of("acked", "3", "readable", "a,b,c"));
    }

    private static Comparison.Result compare(RunRecord reference, RunRecord subject) {
        return Comparison.compare(reference, subject, CONTRACT);
    }

    @Test
    void twoPassesThatAgreeOnTheNamedInvariantsWithTheSameMechanismAreReproduced() {
        Comparison.Result result = compare(reference(Outcome.PASSED), subject(Outcome.PASSED));
        assertThat(result.fidelity()).isEqualTo(FidelityClass.REPRODUCED);
        assertThat(result.conforms()).isTrue();
    }

    @Test
    void agreementThroughADifferentMechanismIsSemanticallyEquivalentNotReproduced() {
        RunRecord ref = run(Role.REFERENCE, Outcome.PASSED, FaultEvidence.ESTABLISHED, "client-side", Map.of("acked", "3", "readable", "a,b,c"));
        RunRecord sub = run(Role.SUBJECT, Outcome.PASSED, FaultEvidence.ESTABLISHED, "wire-loss", Map.of("acked", "3", "readable", "a,b,c"));
        assertThat(compare(ref, sub).fidelity()).isEqualTo(FidelityClass.SEMANTICALLY_EQUIVALENT);
    }

    @Test
    void aSubjectThatFailedWhereAValidReferencePassedIsDivergentAndDoesNotConform() {
        Comparison.Result result = compare(reference(Outcome.PASSED), subject(Outcome.FAILED));
        assertThat(result.fidelity()).isEqualTo(FidelityClass.DIVERGENT);
        assertThat(result.cause()).isEqualTo(Comparison.Cause.SUBJECT_FAILED_WHERE_REFERENCE_PASSED);
        assertThat(result.conforms()).isFalse();
    }

    @Test
    void aDifferingInvariantIsDivergentEvenWhenBothPassed() {
        // an agreed invariant that the expectation does not pin still has to agree between the sides
        Comparison.Contract contract = new Comparison.Contract(Set.of("acked", "readable", "extra"), Map.of("acked", "3"));
        RunRecord ref = run(Role.REFERENCE, Outcome.PASSED, FaultEvidence.NOT_REQUIRED, "none", Map.of("acked", "3", "readable", "a,b,c", "extra", "x"));
        RunRecord sub = run(Role.SUBJECT, Outcome.PASSED, FaultEvidence.NOT_REQUIRED, "none", Map.of("acked", "3", "readable", "a,c,b", "extra", "x"));
        Comparison.Result result = Comparison.compare(ref, sub, contract);
        assertThat(result.fidelity()).isEqualTo(FidelityClass.DIVERGENT);
        assertThat(result.cause()).isEqualTo(Comparison.Cause.INVARIANT_DIFFERS);
        assertThat(result.details()).singleElement().asString().contains("readable").contains("a,b,c").contains("a,c,b");
    }

    @Test
    void twoRunsThatAgreeOnTheSameWrongAnswerAreNotAConformance() {
        Map<String, String> wrong = Map.of("acked", "3", "readable", "a,b");
        RunRecord ref = run(Role.REFERENCE, Outcome.PASSED, FaultEvidence.NOT_REQUIRED, "none", wrong);
        RunRecord sub = run(Role.SUBJECT, Outcome.PASSED, FaultEvidence.NOT_REQUIRED, "none", wrong);
        Comparison.Result result = compare(ref, sub);
        assertThat(result.conforms()).isFalse();
        assertThat(result.fidelity()).isEqualTo(FidelityClass.INCONCLUSIVE);
        assertThat(result.cause()).isEqualTo(Comparison.Cause.REFERENCE_EXPECTATION_NOT_MET);
    }

    @Test
    void twoEquallyIncompleteScansAreNotAConformance() {
        Comparison.Contract contract = new Comparison.Contract(Set.of("physical-scan"),
                Map.of("physical-scan", "complete=true;unique=ESTABLISHED;no-loss=ESTABLISHED"));
        Map<String, String> incomplete = Map.of("physical-scan", "complete=false;unique=UNDECIDED;no-loss=UNDECIDED");
        RunRecord ref = run(Role.REFERENCE, Outcome.PASSED, FaultEvidence.NOT_REQUIRED, "none", incomplete);
        RunRecord sub = run(Role.SUBJECT, Outcome.PASSED, FaultEvidence.NOT_REQUIRED, "none", incomplete);
        Comparison.Result result = Comparison.compare(ref, sub, contract);
        assertThat(result.conforms()).isFalse();
        assertThat(result.fidelity()).isEqualTo(FidelityClass.INCONCLUSIVE);
    }

    @Test
    void aSubjectThatPassedItsRunWithoutShowingTheRequiredBehaviourIsDivergentWhenTheReferenceDid() {
        RunRecord sub = run(Role.SUBJECT, Outcome.PASSED, FaultEvidence.NOT_REQUIRED, "none", Map.of("acked", "3", "readable", "a,c,b"));
        Comparison.Result result = compare(reference(Outcome.PASSED), sub);
        assertThat(result.fidelity()).isEqualTo(FidelityClass.DIVERGENT);
        assertThat(result.cause()).isEqualTo(Comparison.Cause.SUBJECT_EXPECTATION_NOT_MET);
    }

    @Test
    void anInvariantNobodyObservedIsInconclusiveNeverAgreement() {
        RunRecord sub = run(Role.SUBJECT, Outcome.PASSED, FaultEvidence.NOT_REQUIRED, "none", Map.of("acked", "3"));
        Comparison.Result result = compare(reference(Outcome.PASSED), sub);
        assertThat(result.fidelity()).isEqualTo(FidelityClass.INCONCLUSIVE);
        assertThat(result.cause()).isEqualTo(Comparison.Cause.INVARIANT_NOT_OBSERVED);
    }

    @Test
    void aReferenceFailureIsInconclusiveWhateverTheSubjectDid() {
        for (Outcome subjectOutcome : new Outcome[] {Outcome.PASSED, Outcome.FAILED}) {
            Comparison.Result result = compare(reference(Outcome.FAILED), subject(subjectOutcome));
            assertThat(result.fidelity()).isEqualTo(FidelityClass.INCONCLUSIVE);
            assertThat(result.cause()).isEqualTo(Comparison.Cause.REFERENCE_FAILED);
        }
    }

    @Test
    void aReferenceThatCannotInduceTheFaultIsNotASimulatorGapAndNotAConformance() {
        RunRecord ref = run(Role.REFERENCE, Outcome.UNSUPPORTED, FaultEvidence.NOT_ESTABLISHED, "none", Map.of());
        RunRecord sub = run(Role.SUBJECT, Outcome.PASSED, FaultEvidence.ESTABLISHED, "wire-loss", Map.of("acked", "3", "readable", "a,b,c"));
        Comparison.Result result = compare(ref, sub);
        assertThat(result.fidelity()).isEqualTo(FidelityClass.INCONCLUSIVE);
        assertThat(result.cause()).isEqualTo(Comparison.Cause.REFERENCE_UNSUPPORTED);
        assertThat(result.conforms()).isFalse();
    }

    @Test
    void matchingClientOutcomesDoNotConformWhenTheReferencesFaultWasNotEstablished() {
        RunRecord ref = run(Role.REFERENCE, Outcome.PASSED, FaultEvidence.NOT_ESTABLISHED, "wire-loss", Map.of("acked", "3", "readable", "a,b,c"));
        RunRecord sub = run(Role.SUBJECT, Outcome.PASSED, FaultEvidence.ESTABLISHED, "wire-loss", Map.of("acked", "3", "readable", "a,b,c"));
        Comparison.Result result = compare(ref, sub);
        assertThat(result.fidelity()).isEqualTo(FidelityClass.INCONCLUSIVE);
        assertThat(result.cause()).isEqualTo(Comparison.Cause.FAULT_NOT_ESTABLISHED_ON_REFERENCE);
    }

    @Test
    void aSubjectWhoseFaultIsNotShownToHaveHappenedDoesNotConform() {
        RunRecord ref = run(Role.REFERENCE, Outcome.PASSED, FaultEvidence.ESTABLISHED, "wire-loss", Map.of("acked", "3", "readable", "a,b,c"));
        RunRecord sub = run(Role.SUBJECT, Outcome.PASSED, FaultEvidence.NOT_ESTABLISHED, "wire-loss", Map.of("acked", "3", "readable", "a,b,c"));
        assertThat(compare(ref, sub).cause()).isEqualTo(Comparison.Cause.FAULT_NOT_ESTABLISHED_ON_SUBJECT);
    }

    @Test
    void oneSideInducingAFaultTheOtherDoesNotIsInconclusive() {
        RunRecord sub = run(Role.SUBJECT, Outcome.PASSED, FaultEvidence.ESTABLISHED, "wire-loss", Map.of("acked", "3", "readable", "a,b,c"));
        assertThat(compare(reference(Outcome.PASSED), sub).cause()).isEqualTo(Comparison.Cause.FAULT_REQUIREMENT_DISAGREES);
    }

    @Test
    void aSubjectGapIsAnUnsupportedCombinationNotADeviation() {
        Comparison.Result result = compare(reference(Outcome.PASSED), subject(Outcome.UNSUPPORTED));
        assertThat(result.fidelity()).isEqualTo(FidelityClass.INCONCLUSIVE);
        assertThat(result.cause()).isEqualTo(Comparison.Cause.SUBJECT_UNSUPPORTED);
    }

    @Test
    void aVoidRunOnEitherSideIsInconclusive() {
        for (Outcome voided : new Outcome[] {Outcome.INVALID, Outcome.INFRASTRUCTURE_ERROR, Outcome.CANCELLED}) {
            assertThat(compare(reference(voided), subject(Outcome.PASSED)).cause()).isEqualTo(Comparison.Cause.VOID_RUN);
            assertThat(compare(reference(Outcome.PASSED), subject(voided)).cause()).isEqualTo(Comparison.Cause.VOID_RUN);
        }
        RunRecord incomplete = new RunRecord(Role.SUBJECT, provenance("kfake", "3.9.0"), "produce.acked-durable", "default",
                Outcome.PASSED, false, FaultEvidence.NOT_REQUIRED, "none", Map.of("acked", "3", "readable", "a,b,c"));
        assertThat(compare(reference(Outcome.PASSED), incomplete).cause()).isEqualTo(Comparison.Cause.VOID_RUN);
    }

    @Test
    void aTargetThatCannotRunTheScenarioIsInapplicable() {
        assertThat(compare(reference(Outcome.PASSED), subject(Outcome.INAPPLICABLE)).fidelity()).isEqualTo(FidelityClass.INAPPLICABLE);
    }

    @Test
    void missingProvenanceCanNeverBeReproduced() {
        Provenance incomplete = new Provenance("0.1.0", "kfake", "1", "3.9.0", " ", "kafka-clients", "3.9.0", CONFIG);
        RunRecord sub = new RunRecord(Role.SUBJECT, incomplete, "produce.acked-durable", "default", Outcome.PASSED, true,
                FaultEvidence.NOT_REQUIRED, "none", Map.of("acked", "3", "readable", "a,b,c"));
        Comparison.Result result = compare(reference(Outcome.PASSED), sub);
        assertThat(result.fidelity()).isEqualTo(FidelityClass.INCONCLUSIVE);
        assertThat(result.cause()).isEqualTo(Comparison.Cause.MISSING_PROVENANCE);
    }

    @Test
    void runsThatDidNotShareTheKafkaReleaseOrTheClientConfigurationAreNotCompared() {
        RunRecord otherRelease = new RunRecord(Role.SUBJECT, provenance("kfake", "4.0.0"), "produce.acked-durable", "default",
                Outcome.PASSED, true, FaultEvidence.NOT_REQUIRED, "none", Map.of("acked", "3", "readable", "a,b,c"));
        assertThat(compare(reference(Outcome.PASSED), otherRelease).cause()).isEqualTo(Comparison.Cause.NOT_COMPARABLE_CONFIGURATION);
        Provenance otherConfig = new Provenance("0.1.0", "kfake", "1", "3.9.0", "p", "kafka-clients", "3.9.0", Map.of("acks", "1"));
        RunRecord sub = new RunRecord(Role.SUBJECT, otherConfig, "produce.acked-durable", "default", Outcome.PASSED, true,
                FaultEvidence.NOT_REQUIRED, "none", Map.of("acked", "3", "readable", "a,b,c"));
        assertThat(compare(reference(Outcome.PASSED), sub).cause()).isEqualTo(Comparison.Cause.NOT_COMPARABLE_CONFIGURATION);
    }

    @Test
    void theArgumentsAreAReferenceThenASubjectAndAtLeastOneInvariant() {
        assertThatThrownBy(() -> Comparison.compare(subject(Outcome.PASSED), reference(Outcome.PASSED), CONTRACT))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Comparison.Contract(Set.of(), Map.of())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Comparison.Contract(INVARIANTS, Map.of())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Comparison.Contract(INVARIANTS, Map.of("other", "x"))).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void theReportKeepsTheEvidenceOfADivergenceWithItsProvenance() {
        RunRecord ref = reference(Outcome.PASSED);
        RunRecord sub = subject(Outcome.FAILED);
        String json = ConformanceReport.toJson(ref, sub, compare(ref, sub));
        assertThat(json).contains("\"fidelity\": \"Divergent\"").contains("\"conforms\": false")
                .contains("\"kafkaRelease\": \"3.9.0\"").contains("\"backend\": \"kfake\"").contains("kafka-clients 3.9.0");
    }
}
