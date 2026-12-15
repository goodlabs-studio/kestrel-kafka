// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.conformance;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Tag;
import studio.goodlabs.kafka.kestrel.conformance.QualificationReport.SourceVerification;

/**
 * The pre-consolidation qualification baseline (#525) keeps its original eight-field evidence and converts to the current nine-field
 * report with source verification not assessed. The conversion never invents a verified status from admission or from a pass.
 */
@Tag("slice:S15")
class HistoricalQualificationBaselineTest {
    private static String resource(String name) throws IOException {
        try (var in = HistoricalQualificationBaselineTest.class.getResourceAsStream("/qualification/" + name)) {
            return new String(Objects.requireNonNull(in, name).readAllBytes(), StandardCharsets.UTF_8).replace("\r\n", "\n");
        }
    }

    @Test void conversionPreservesEveryHistoricalFieldAndMarksSourceNotAssessed() throws IOException {
        var legacy = resource("pre-consolidation-source.8field.tsv");
        var converted = HistoricalQualificationBaseline.convert(legacy);
        assertThat(converted).hasSize(162);
        assertThat(converted).allMatch(row -> row.source() == SourceVerification.NOT_ASSESSED);
        assertThat(converted.get(0).key()).isEqualTo("admin.expand-alter-topic@1");
        assertThat(converted.get(0).admission().text()).isEqualTo("admitted");
        assertThat(converted.get(0).result().text()).isEqualTo("passed");
        assertThat(converted.get(0).blocker()).isEmpty();
        assertThat(converted.get(0).lane()).isEqualTo("source");
        var refused = converted.stream().filter(r -> r.key().equals("admin.multi-resource-create-topics@1")).findFirst().orElseThrow();
        assertThat(refused.admission().text()).isEqualTo("refused-at-preflight");
        assertThat(refused.result().text()).isEqualTo("not-qualified");
        assertThat(refused.blocker()).contains("#379");
        assertThat(refused.lane()).isEqualTo("source");
    }

    @Test void theCommittedNineFieldBaselineIsExactlyTheConversionOfThePreservedOriginal() throws IOException {
        var legacy = resource("pre-consolidation-source.8field.tsv");
        var expected = resource("pre-consolidation-baseline.tsv");
        assertThat(HistoricalQualificationBaseline.render(legacy)).isEqualTo(expected);
        assertThat(QualificationReport.parse(expected)).hasSize(162)
                .allMatch(row -> row.source() == SourceVerification.NOT_ASSESSED);
    }

    @Test void aNineFieldHeaderOrWrongFieldCountIsRefused() {
        assertThatThrownBy(() -> HistoricalQualificationBaseline.convert(QualificationReport.HEADER + "\n"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("pre-consolidation");
        assertThatThrownBy(() -> HistoricalQualificationBaseline.convert(HistoricalQualificationBaseline.LEGACY_HEADER + "\na\t1\tp\tb\tadmitted\tpassed\tsource\n"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("expected 8 fields");
    }
}
