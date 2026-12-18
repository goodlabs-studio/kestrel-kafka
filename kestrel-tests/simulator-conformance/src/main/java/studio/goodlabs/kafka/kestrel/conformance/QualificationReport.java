// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.conformance;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;

/**
 * The machine-readable record of one managed qualification inventory run (#344): one {@link Row} per registered catalogue revision, in a
 * deterministic order, as tab-separated text. It is generated evidence of what one run established, written by the inventory itself; it is
 * never committed and is not a support matrix. {@link QualificationComparison} compares two such reports.
 *
 * <p>The format has a header line and one line per row: {@code id, revision, provider, backend, admission, source, result, blocker, lane}. The
 * blocker is the provider's refusal text verbatim, with backslash, tab, line feed and carriage return escaped as {@code \\ \t \n \r}.
 * The consumer-acceptance project writes the same format from its own source, because it may depend on the published artifacts only.
 */
public final class QualificationReport {
    private QualificationReport() {}

    public static final String HEADER = "id\trevision\tprovider\tbackend\tadmission\tsource\tresult\tblocker\tlane";

    /** Whether the provider's preflight admitted the revision. */
    public enum Admission {
        ADMITTED("admitted"), REFUSED_AT_PREFLIGHT("refused-at-preflight");

        private final String text;
        Admission(String text) { this.text = text; }
        public String text() { return text; }
        static Admission of(String text) {
            for (var a : values()) if (a.text.equals(text)) return a;
            throw new IllegalArgumentException("unknown admission status: " + text);
        }
    }

    /**
     * Whether every operation kind the revision's plan hands an executor has a passing source-verification contract test: the second of the three
     * separate statuses of S15 (preflight admitted, source verified, artifact qualified). It is established by the contract tests of the executor
     * over a fake peer and never derived from admission or from a run. {@link #NOT_ASSESSED} is not a weaker verified: the lane had no source
     * verification evidence to consult (the pinned lane sees only artifacts, never the sources' tests).
     */
    public enum SourceVerification {
        VERIFIED("verified"), UNVERIFIED("unverified"), NOT_ASSESSED("not-assessed");

        private final String text;
        SourceVerification(String text) { this.text = text; }
        public String text() { return text; }
        static SourceVerification of(String text) {
            for (var v : values()) if (v.text.equals(text)) return v;
            throw new IllegalArgumentException("unknown source verification status: " + text);
        }
    }

    /** What the run established: an admitted revision that was run and passed, or a refused one that is not qualified. */
    public enum Result {
        PASSED("passed"), NOT_QUALIFIED("not-qualified");

        private final String text;
        Result(String text) { this.text = text; }
        public String text() { return text; }
        static Result of(String text) {
            for (var r : values()) if (r.text.equals(text)) return r;
            throw new IllegalArgumentException("unknown qualification result: " + text);
        }
    }

    /**
     * One revision as one lane established it, with three separate statuses: {@code admission} (the provider's preflight accepted the plan),
     * {@code source} (the executor's contract tests verify every operation kind of the plan) and {@code result} (the revision ran in this lane
     * and ended with a recorded outcome; in the pinned lane that is artifact qualification). An admitted row is passed and has no blocker; a
     * refused row is not qualified and names its blocker. No status is derived from another.
     */
    public record Row(String id, String revision, String provider, String backend, Admission admission, SourceVerification source, Result result, String blocker, String lane) {
        public Row {
            Objects.requireNonNull(id); Objects.requireNonNull(revision); Objects.requireNonNull(provider); Objects.requireNonNull(backend);
            Objects.requireNonNull(admission); Objects.requireNonNull(source); Objects.requireNonNull(result); Objects.requireNonNull(blocker); Objects.requireNonNull(lane);
            if (id.isBlank() || revision.isBlank() || lane.isBlank()) throw new IllegalArgumentException("a row names its id, revision and lane");
            if (admission == Admission.ADMITTED && (result != Result.PASSED || !blocker.isEmpty()))
                throw new IllegalArgumentException(QualificationReport.key(id, revision) + ": an admitted revision is passed and has no blocker");
            if (admission == Admission.REFUSED_AT_PREFLIGHT && (result != Result.NOT_QUALIFIED || blocker.isBlank()))
                throw new IllegalArgumentException(QualificationReport.key(id, revision) + ": a refused revision is not qualified and names its blocker");
        }

        public String key() { return QualificationReport.key(id, revision); }
        public boolean passed() { return result == Result.PASSED; }
    }

    public static String key(String id, String revision) { return id + "@" + revision; }

    /** The order of a report: id, then revision (numerically when both are whole numbers), then lane. */
    private static final Comparator<Row> ORDER = Comparator.comparing(Row::id)
            .thenComparing((a, b) -> compareRevisions(a.revision(), b.revision()))
            .thenComparing(Row::lane);

    private static int compareRevisions(String a, String b) {
        try { return Long.compare(Long.parseLong(a), Long.parseLong(b)); } catch (NumberFormatException e) { return a.compareTo(b); }
    }

    public static String render(List<Row> rows) {
        var sorted = new ArrayList<>(rows);
        sorted.sort(ORDER);
        var out = new StringBuilder(HEADER).append('\n');
        for (var r : sorted) {
            out.append(String.join("\t", r.id(), r.revision(), r.provider(), r.backend(), r.admission().text(), r.source().text(), r.result().text(), escape(r.blocker()), r.lane())).append('\n');
        }
        return out.toString();
    }

    public static void write(Path file, List<Row> rows) {
        try {
            Files.createDirectories(file.toAbsolutePath().getParent());
            Files.writeString(file, render(rows), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public static List<Row> read(Path file) {
        try {
            return parse(Files.readString(file, StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new UncheckedIOException("cannot read the qualification report " + file, e);
        }
    }

    public static List<Row> parse(String text) {
        var lines = text.lines().toList();
        if (lines.isEmpty() || !lines.get(0).equals(HEADER)) throw new IllegalArgumentException("not a qualification report: the header line is missing or different");
        var rows = new ArrayList<Row>();
        for (int i = 1; i < lines.size(); i++) {
            if (lines.get(i).isEmpty()) continue;
            var f = lines.get(i).split("\t", -1);
            if (f.length != 9) throw new IllegalArgumentException("line " + (i + 1) + ": expected 9 fields, found " + f.length);
            rows.add(new Row(f[0], f[1], f[2], f[3], Admission.of(f[4]), SourceVerification.of(f[5]), Result.of(f[6]), unescape(f[7]), f[8]));
        }
        return List.copyOf(rows);
    }

    static String escape(String s) {
        return s.replace("\\", "\\\\").replace("\t", "\\t").replace("\n", "\\n").replace("\r", "\\r");
    }

    static String unescape(String s) {
        var out = new StringBuilder();
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c != '\\') { out.append(c); continue; }
            if (++i == s.length()) throw new IllegalArgumentException("a blocker ends in a lone backslash");
            switch (s.charAt(i)) {
                case '\\' -> out.append('\\');
                case 't' -> out.append('\t');
                case 'n' -> out.append('\n');
                case 'r' -> out.append('\r');
                default -> throw new IllegalArgumentException("unknown escape in a blocker: \\" + s.charAt(i));
            }
        }
        return out.toString();
    }
}
