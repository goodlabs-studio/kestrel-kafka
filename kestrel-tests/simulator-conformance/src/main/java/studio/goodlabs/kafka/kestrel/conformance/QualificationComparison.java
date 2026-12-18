// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.conformance;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * The gate over qualification reports (#344). Four rules, none of which lists a revision:
 *
 * <ol>
 *   <li>The three statuses stay separate (S15): the source lane must have assessed source verification for every revision, and an admitted
 *       revision whose plan holds an operation kind that no passing contract test verifies fails by name; the pinned lane sees only the
 *       artifacts and so must not claim a source verification it cannot establish. Neither is derived from admission or from a run.</li>
 *   <li>The source lane and the pinned lane must agree on every revision (admission, result, blocker, provider and backend): what the
 *       repository qualifies and what the distributed artifacts qualify are one statement.</li>
 *   <li>Against a baseline (the report of a previous build), a revision that passed there and is refused, not qualified or absent now is a
 *       regression and fails the gate, unless a justification names that exact revision and says why: reduced admission must be justified.</li>
 *   <li>A revision that now passes and did not before (refused, or new) is an improvement, reported and never a failure.</li>
 * </ol>
 *
 * A justification that names a revision that did not regress is reported as unused, so stale ones can be removed; it never fails the gate.
 * Run as {@code main}: {@code --source <file> [--pinned <file>] [--baseline <file>] [--justifications <file>]}; exit status 1 on failure.
 */
public final class QualificationComparison {
    private QualificationComparison() {}

    /** What the comparison found. {@link #passed()} is the gate. */
    public record Result(List<String> failures, List<String> justified, List<String> improvements, List<String> notes) {
        public boolean passed() { return failures.isEmpty(); }

        public String render() {
            var out = new StringBuilder();
            failures.forEach(f -> out.append("FAIL ").append(f).append('\n'));
            justified.forEach(f -> out.append("JUSTIFIED ").append(f).append('\n'));
            improvements.forEach(f -> out.append("IMPROVED ").append(f).append('\n'));
            notes.forEach(f -> out.append("NOTE ").append(f).append('\n'));
            out.append(passed() ? "qualification gate: passed" : "qualification gate: FAILED").append('\n');
            return out.toString();
        }
    }

    /** Parses a justification file: one {@code id@revision reason} per line, {@code #} comments and blank lines ignored; a reason is required. */
    public static Map<String, String> parseJustifications(String text) {
        var out = new LinkedHashMap<String, String>();
        int n = 0;
        for (var raw : text.lines().toList()) {
            n++;
            var line = raw.strip();
            if (line.isEmpty() || line.startsWith("#")) continue;
            var parts = line.split("\\s+", 2);
            if (parts.length < 2 || parts[1].isBlank() || !parts[0].contains("@"))
                throw new IllegalArgumentException("justification line " + n + " must be '<id>@<revision> <why the admission is reduced>': " + raw);
            out.put(parts[0], parts[1].strip());
        }
        return out;
    }

    public static Result compare(List<QualificationReport.Row> source, Optional<List<QualificationReport.Row>> pinned,
            Optional<List<QualificationReport.Row>> baseline, Map<String, String> justifications) {
        var failures = new ArrayList<String>();
        var justified = new ArrayList<String>();
        var improvements = new ArrayList<String>();
        var notes = new ArrayList<String>();
        var sourceByKey = byKey(source);
        var regressed = new TreeSet<String>();

        for (var row : sourceByKey.values()) {
            if (row.source() == QualificationReport.SourceVerification.NOT_ASSESSED)
                failures.add(row.key() + ": the source lane did not assess source verification (no source-verification evidence was supplied to the inventory)");
            else if (row.admission() == QualificationReport.Admission.ADMITTED && row.source() == QualificationReport.SourceVerification.UNVERIFIED)
                failures.add(row.key() + ": admitted by the provider but not source-verified: an operation kind of its plan has no passing source-verification contract test");
        }
        pinned.ifPresent(rows -> {
            for (var row : rows)
                if (row.source() != QualificationReport.SourceVerification.NOT_ASSESSED)
                    failures.add(row.key() + ": the pinned lane reports source verification '" + row.source().text() + "', which only the source lane can establish");
        });

        if (pinned.isPresent()) {
            var pinnedByKey = byKey(pinned.get());
            var keys = new TreeSet<>(sourceByKey.keySet());
            keys.addAll(pinnedByKey.keySet());
            for (var key : keys) {
                var s = sourceByKey.get(key);
                var p = pinnedByKey.get(key);
                if (s == null) failures.add(key + ": the pinned lane qualified a revision the source lane did not report");
                else if (p == null) failures.add(key + ": the source lane reported a revision the pinned lane did not");
                else if (!s.admission().equals(p.admission()) || !s.result().equals(p.result()) || !s.blocker().equals(p.blocker())
                        || !s.provider().equals(p.provider()) || !s.backend().equals(p.backend()))
                    failures.add(key + ": the source lane and the pinned lane disagree (source: " + describe(s) + "; pinned: " + describe(p) + ")");
            }
        } else {
            notes.add("no pinned report supplied: the source lane was not compared with the pinned lane");
        }

        if (baseline.isPresent()) {
            var baselineByKey = byKey(baseline.get());
            var lanes = new LinkedHashMap<String, Map<String, QualificationReport.Row>>();
            lanes.put("source", sourceByKey);
            pinned.ifPresent(p -> lanes.put("pinned", byKey(p)));
            for (var lane : lanes.entrySet()) {
                for (var before : baselineByKey.values()) {
                    var now = lane.getValue().get(before.key());
                    if (before.passed() && (now == null || !now.passed())) {
                        regressed.add(before.key());
                        var what = before.key() + " (" + lane.getKey() + "): passed in the baseline, now "
                                + (now == null ? "absent from the report" : describe(now));
                        var why = justifications.get(before.key());
                        if (why == null) failures.add(what + "; reduced admission needs a justification naming " + before.key());
                        else justified.add(what + "; justified: " + why);
                    } else if (!before.passed() && now != null && now.passed()) {
                        improvements.add(before.key() + " (" + lane.getKey() + "): " + describe(before) + " in the baseline, now passed");
                    }
                }
                for (var now : lane.getValue().values()) {
                    if (!baselineByKey.containsKey(now.key()) && now.passed())
                        improvements.add(now.key() + " (" + lane.getKey() + "): not in the baseline, now passed");
                }
            }
        } else {
            notes.add("no baseline supplied: no revision was compared with a previous build");
        }
        for (var name : justifications.keySet())
            if (!regressed.contains(name)) notes.add("unused justification (that revision did not regress): " + name);
        return new Result(List.copyOf(failures), List.copyOf(justified), List.copyOf(improvements), List.copyOf(notes));
    }

    private static String describe(QualificationReport.Row r) {
        return r.result().text() + " [" + r.admission().text() + ", source " + r.source().text() + "]" + (r.blocker().isEmpty() ? "" : " " + r.blocker());
    }

    private static Map<String, QualificationReport.Row> byKey(List<QualificationReport.Row> rows) {
        var map = new TreeMap<String, QualificationReport.Row>();
        for (var r : rows) {
            if (map.put(r.key(), r) != null) throw new IllegalArgumentException("a report names " + r.key() + " twice");
        }
        return map;
    }

    public static void main(String[] args) throws IOException {
        var options = new LinkedHashMap<String, String>();
        for (int i = 0; i < args.length; i += 2) {
            if (!args[i].startsWith("--") || i + 1 >= args.length)
                throw new IllegalArgumentException("usage: --source <file> [--pinned <file>] [--baseline <file>] [--justifications <file>]");
            options.put(args[i].substring(2), args[i + 1]);
        }
        var source = options.get("source");
        if (source == null) throw new IllegalArgumentException("--source <file> is required");
        Map<String, String> justifications = options.containsKey("justifications")
                ? parseJustifications(Files.readString(Path.of(options.get("justifications")), StandardCharsets.UTF_8)) : Map.of();
        var result = compare(QualificationReport.read(Path.of(source)),
                Optional.ofNullable(options.get("pinned")).map(p -> QualificationReport.read(Path.of(p))),
                Optional.ofNullable(options.get("baseline")).map(p -> QualificationReport.read(Path.of(p))), justifications);
        System.out.print(result.render());
        if (!result.passed()) System.exit(1);
    }
}
