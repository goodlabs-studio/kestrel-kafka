// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.conformance;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.conformance.QualificationReport.Admission;
import studio.goodlabs.kafka.kestrel.conformance.QualificationReport.Result;
import studio.goodlabs.kafka.kestrel.conformance.QualificationReport.Row;
import studio.goodlabs.kafka.kestrel.conformance.QualificationReport.SourceVerification;
import org.junit.jupiter.api.Tag;

/** The qualification gate over fixture reports: regression, justified regression, improvement, lane disagreement, and the report format. */
@Tag("slice:S15")
class QualificationComparisonTest {
    /** The pinned lane sees only artifacts, so it assesses no source verification; the source lane has verified every revision here. */
    private static SourceVerification assessed(String lane) { return lane.equals("pinned") ? SourceVerification.NOT_ASSESSED : SourceVerification.VERIFIED; }

    private static Row passed(String id, String lane) { return new Row(id, "1", "provider@1", "kfake", Admission.ADMITTED, assessed(lane), Result.PASSED, "", lane); }

    private static Row refused(String id, String blocker, String lane) {
        return new Row(id, "1", "provider@1", "kfake", Admission.REFUSED_AT_PREFLIGHT, assessed(lane), Result.NOT_QUALIFIED, blocker, lane);
    }

    @Test void aRevisionThatPassedAndIsNowRefusedIsARegression() {
        var baseline = List.of(passed("a", "source"), passed("b", "source"));
        var now = List.of(passed("a", "source"), refused("b", "[x] blocked", "source"));
        var result = QualificationComparison.compare(now, Optional.empty(), Optional.of(baseline), Map.of());
        assertThat(result.passed()).isFalse();
        assertThat(result.failures()).singleElement().asString().contains("b@1", "passed in the baseline", "[x] blocked", "needs a justification");
    }

    @Test void aRevisionThatPassedAndIsNowAbsentIsARegression() {
        var result = QualificationComparison.compare(List.of(passed("a", "source")), Optional.empty(),
                Optional.of(List.of(passed("a", "source"), passed("b", "source"))), Map.of());
        assertThat(result.failures()).singleElement().asString().contains("b@1", "absent");
    }

    @Test void aJustifiedRegressionIsAllowedAndReportedWithItsReason() {
        var baseline = List.of(passed("b", "source"));
        var now = List.of(refused("b", "[x] blocked", "source"));
        var result = QualificationComparison.compare(now, Optional.empty(), Optional.of(baseline), Map.of("b@1", "the executor no longer admits it (#1)"));
        assertThat(result.passed()).isTrue();
        assertThat(result.justified()).singleElement().asString().contains("b@1", "the executor no longer admits it (#1)");
    }

    @Test void aJustificationNamesTheExactRevisionAndAStaleOneIsOnlyANote() {
        var baseline = List.of(passed("b", "source"));
        var now = List.of(refused("b", "[x] blocked", "source"));
        var wrongRevision = QualificationComparison.compare(now, Optional.empty(), Optional.of(baseline), Map.of("b@2", "why"));
        assertThat(wrongRevision.passed()).isFalse();
        assertThat(wrongRevision.notes()).anyMatch(n -> n.contains("unused justification") && n.contains("b@2"));
    }

    @Test void anImprovementOrANewPassingRevisionIsReportedAndNeverAFailure() {
        var baseline = List.of(refused("a", "[x] blocked", "source"));
        var now = List.of(passed("a", "source"), passed("c", "source"));
        var result = QualificationComparison.compare(now, Optional.empty(), Optional.of(baseline), Map.of());
        assertThat(result.passed()).isTrue();
        assertThat(result.improvements()).hasSize(2).anyMatch(i -> i.contains("a@1")).anyMatch(i -> i.contains("c@1"));
    }

    @Test void aNewRefusedRevisionIsNotARegressionAndAStillRefusedOneIsQuiet() {
        var result = QualificationComparison.compare(List.of(refused("a", "[x] other words", "source"), refused("n", "[y] new", "source")),
                Optional.empty(), Optional.of(List.of(refused("a", "[x] blocked", "source"))), Map.of());
        assertThat(result.passed()).isTrue();
        assertThat(result.improvements()).isEmpty();
    }

    @Test void theSourceAndPinnedLanesMustAgree() {
        var source = List.of(passed("a", "source"), refused("b", "[x] blocked", "source"));
        var agreeing = List.of(passed("a", "pinned"), refused("b", "[x] blocked", "pinned"));
        assertThat(QualificationComparison.compare(source, Optional.of(agreeing), Optional.empty(), Map.of()).passed()).isTrue();

        var otherResult = List.of(refused("a", "[x] blocked", "pinned"), refused("b", "[x] blocked", "pinned"));
        assertThat(QualificationComparison.compare(source, Optional.of(otherResult), Optional.empty(), Map.of()).failures())
                .singleElement().asString().contains("a@1", "disagree");

        var otherBlocker = List.of(passed("a", "pinned"), refused("b", "[x] different words", "pinned"));
        assertThat(QualificationComparison.compare(source, Optional.of(otherBlocker), Optional.empty(), Map.of()).passed()).isFalse();

        var missing = List.of(passed("a", "pinned"));
        assertThat(QualificationComparison.compare(source, Optional.of(missing), Optional.empty(), Map.of()).failures())
                .singleElement().asString().contains("b@1", "pinned lane did not");
    }

    @Test void aRegressionInEitherLaneFailsTheGate() {
        var baseline = List.of(passed("a", "source"));
        var source = List.of(passed("a", "source"));
        var pinned = List.of(refused("a", "[x] blocked", "pinned"));
        var result = QualificationComparison.compare(source, Optional.of(pinned), Optional.of(baseline), Map.of());
        assertThat(result.failures()).anyMatch(f -> f.contains("disagree")).anyMatch(f -> f.contains("(pinned)") && f.contains("passed in the baseline"));
    }

    @Test void aJustificationNeedsAReason() {
        assertThatThrownBy(() -> QualificationComparison.parseJustifications("b@1\n")).isInstanceOf(IllegalArgumentException.class);
        assertThat(QualificationComparison.parseJustifications("# why\n\nb@1   the reason  \n")).containsExactly(Map.entry("b@1", "the reason"));
    }

    @Test void aReportIsDeterministicAndKeepsABlockerVerbatim() {
        var odd = "[x] tab\there, new\nline, back\\slash\r";
        var rows = List.of(refused("z", odd, "source"), passed("a", "source"),
                new Row("a", "10", "provider@1", "kfake", Admission.ADMITTED, SourceVerification.UNVERIFIED, Result.PASSED, "", "source"),
                new Row("a", "2", "provider@1", "kfake", Admission.ADMITTED, SourceVerification.NOT_ASSESSED, Result.PASSED, "", "source"));
        var text = QualificationReport.render(rows);
        assertThat(QualificationReport.render(java.util.stream.Stream.concat(rows.subList(2, 4).stream(), rows.subList(0, 2).stream()).toList())).isEqualTo(text);
        assertThat(text.lines().skip(1).map(l -> l.split("\t")[0] + "@" + l.split("\t")[1]).toList()).containsExactly("a@1", "a@2", "a@10", "z@1");
        assertThat(text.lines()).hasSize(5);
        assertThat(QualificationReport.parse(text)).containsExactlyInAnyOrderElementsOf(rows);
        assertThat(QualificationReport.parse(text).stream().filter(r -> r.id().equals("z")).findFirst().orElseThrow().blocker()).isEqualTo(odd);
    }

    /** The three statuses of S15 are three columns: each row can hold any combination, and the report keeps them apart through a round trip. */
    @Test void theThreeStatusesAreSeparateColumnsOfARowAndSurviveARoundTrip() {
        var rows = List.of(
                new Row("a", "1", "provider@1", "kfake", Admission.ADMITTED, SourceVerification.VERIFIED, Result.PASSED, "", "source"),
                new Row("b", "1", "provider@1", "kfake", Admission.ADMITTED, SourceVerification.UNVERIFIED, Result.PASSED, "", "source"),
                new Row("c", "1", "provider@1", "kfake", Admission.REFUSED_AT_PREFLIGHT, SourceVerification.VERIFIED, Result.NOT_QUALIFIED, "[x] blocked", "source"),
                new Row("a", "1", "provider@1", "kfake", Admission.ADMITTED, SourceVerification.NOT_ASSESSED, Result.PASSED, "", "pinned"));
        var text = QualificationReport.render(rows);
        assertThat(text.lines().findFirst()).contains("id\trevision\tprovider\tbackend\tadmission\tsource\tresult\tblocker\tlane");
        assertThat(QualificationReport.parse(text)).containsExactlyInAnyOrderElementsOf(rows);
        assertThatThrownBy(() -> QualificationReport.parse(text.replace("\tverified\t", "\tproven\t"))).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("source verification");
    }

    @Test void anAdmittedRevisionWithAnUnverifiedOperationKindFailsTheGateByName() {
        var unverified = new Row("a", "1", "provider@1", "kfake", Admission.ADMITTED, SourceVerification.UNVERIFIED, Result.PASSED, "", "source");
        var result = QualificationComparison.compare(List.of(unverified, passed("b", "source")), Optional.empty(), Optional.empty(), Map.of());
        assertThat(result.passed()).isFalse();
        assertThat(result.failures()).singleElement().asString().contains("a@1", "not source-verified");
    }

    @Test void aRefusedRevisionNeedsNoSourceVerificationButTheSourceLaneMustHaveAssessedIt() {
        var refusedUnverified = new Row("r", "1", "provider@1", "kfake", Admission.REFUSED_AT_PREFLIGHT, SourceVerification.UNVERIFIED, Result.NOT_QUALIFIED, "[x] blocked", "source");
        assertThat(QualificationComparison.compare(List.of(refusedUnverified), Optional.empty(), Optional.empty(), Map.of()).passed()).isTrue();
        var unassessed = new Row("r", "1", "provider@1", "kfake", Admission.ADMITTED, SourceVerification.NOT_ASSESSED, Result.PASSED, "", "source");
        assertThat(QualificationComparison.compare(List.of(unassessed), Optional.empty(), Optional.empty(), Map.of()).failures())
                .singleElement().asString().contains("r@1", "did not assess");
    }

    @Test void thePinnedLaneCannotClaimASourceVerificationItCannotEstablish() {
        var source = List.of(passed("a", "source"));
        var claiming = List.of(new Row("a", "1", "provider@1", "kfake", Admission.ADMITTED, SourceVerification.VERIFIED, Result.PASSED, "", "pinned"));
        var result = QualificationComparison.compare(source, Optional.of(claiming), Optional.empty(), Map.of());
        assertThat(result.failures()).singleElement().asString().contains("a@1", "pinned lane", "only the source lane");
    }

    @Test void aRowThatContradictsItselfIsRefused() {
        assertThatThrownBy(() -> new Row("a", "1", "p@1", "kfake", Admission.ADMITTED, SourceVerification.VERIFIED, Result.NOT_QUALIFIED, "", "source")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Row("a", "1", "p@1", "kfake", Admission.REFUSED_AT_PREFLIGHT, SourceVerification.VERIFIED, Result.NOT_QUALIFIED, " ", "source")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> QualificationReport.parse("nonsense\n")).isInstanceOf(IllegalArgumentException.class);
    }
}
