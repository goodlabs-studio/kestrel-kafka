// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.conformance;

import java.util.ArrayList;
import java.util.List;
import studio.goodlabs.kafka.kestrel.conformance.QualificationReport.Admission;
import studio.goodlabs.kafka.kestrel.conformance.QualificationReport.Result;
import studio.goodlabs.kafka.kestrel.conformance.QualificationReport.Row;
import studio.goodlabs.kafka.kestrel.conformance.QualificationReport.SourceVerification;

/**
 * Converts the pre-consolidation managed qualification baseline (#525 comment of 2026-12-11) from the eight-field report shape that
 * preceded source-verification status into the current nine-field {@link QualificationReport} shape. Historical source verification is
 * represented as {@link SourceVerification#NOT_ASSESSED}: it was never established at that head and must not be inferred from admission
 * or from a successful run. Revision identities, admissions, results, blockers and lanes are preserved unchanged.
 */
public final class HistoricalQualificationBaseline {
    private HistoricalQualificationBaseline() {}

    /** The eight-field header of the preserved original baseline. */
    public static final String LEGACY_HEADER = "id\trevision\tprovider\tbackend\tadmission\tresult\tblocker\tlane";

    /**
     * Converts an eight-field historical report into the current nine-field form. The original text is preserved as evidence: every data
     * field other than the inserted {@code source} column is copied verbatim after unescaping the blocker the same way
     * {@link QualificationReport} does.
     */
    public static List<Row> convert(String legacyText) {
        var lines = legacyText.lines().toList();
        if (lines.isEmpty() || !lines.get(0).equals(LEGACY_HEADER))
            throw new IllegalArgumentException("not a pre-consolidation qualification baseline: the header line is missing or different");
        var rows = new ArrayList<Row>();
        for (int i = 1; i < lines.size(); i++) {
            if (lines.get(i).isEmpty()) continue;
            var f = lines.get(i).split("\t", -1);
            if (f.length != 8) throw new IllegalArgumentException("line " + (i + 1) + ": expected 8 fields, found " + f.length);
            rows.add(new Row(f[0], f[1], f[2], f[3], Admission.of(f[4]), SourceVerification.NOT_ASSESSED, Result.of(f[5]),
                    QualificationReport.unescape(f[6]), f[7]));
        }
        return List.copyOf(rows);
    }

    /** Renders the converted rows as a current {@link QualificationReport}. */
    public static String render(String legacyText) {
        return QualificationReport.render(convert(legacyText));
    }
}
