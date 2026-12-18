// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.conformance;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import javax.xml.parsers.DocumentBuilderFactory;
import org.w3c.dom.Element;

/**
 * The executable gate of the final integration slice (S22, #525): it fails <em>by name</em> for any slice of the programme whose executable
 * done-criteria are not present and green. Nothing here lists a slice or a test.
 *
 * <ul>
 *   <li><b>The required slices</b> are the rows of the ordered implementation plan of the consolidation design (section 15): every table row
 *       that opens with {@code **S<n> ...**}, except the row whose title says it is the gate itself and the row whose title says it is
 *       carried "alongside every slice" (the documentation slice: it has no done-criteria of its own, each slice's own include its documentation,
 *       and the documentation build, not this gate, verifies the documents; the gate names it so that the omission is visible). A slice added
 *       to that table is required with no edit here, and a slice removed from it is no longer required: the plan is the one list.</li>
 *   <li><b>The evidence of a slice</b> is the test classes that declare it with {@code @Tag("slice:S<n>")} (one annotation to a line, as the
 *       formatter writes them), next to the test, in the source of the repository. A required slice that no test declares fails by name (a slice whose done-criteria were removed, the deliberate negative
 *       control of {@code SliceGateTest}); a tag that names a slice the plan does not hold fails too, so a mark cannot outlive its slice or be
 *       misspelt into silence.</li>
 *   <li><b>Green</b> is read from what the build produced: each evidence class must have a JUnit result with at least one test, none failed or
 *       errored and none skipped. A class with no result did not run, and that is a failure, never a pass.</li>
 * </ul>
 *
 * The gate establishes that the declared evidence exists and passed. Whether the declared tests are sufficient for the slice's done-criteria is a
 * review judgement the gate cannot make, and it keeps no count and no matrix: what it prints is the failures, by slice, and a verdict.
 *
 * <p>Run as {@code main}: {@code --design <file> --repository <root>}; exit status 1 on failure.
 */
public final class SliceGate {
    private SliceGate() {}

    private static final Pattern ROW = Pattern.compile("^\\| \\*\\*(S\\d+[a-z]?)\\b([^|]*)\\|");
    private static final Pattern TAG = Pattern.compile("(?m)^\\s*@(?:org\\.junit\\.jupiter\\.api\\.)?Tag\\(\\s*\"slice:(S\\d+[a-z]?)\"\\s*\\)");
    private static final Pattern PACKAGE = Pattern.compile("(?m)^package\\s+([\\w.]+)\\s*;");
    private static final String GATE_MARK = "(gate)";
    private static final String DOCUMENTATION_MARK = "(alongside every slice)";

    /** What one JUnit result file established for a class. */
    public record Result(int tests, int failures, int errors, int skipped) {
        boolean green() { return tests > 0 && failures == 0 && errors == 0 && skipped == 0; }

        String describe() { return tests + " tests, " + failures + " failed, " + errors + " errored, " + skipped + " skipped"; }
    }

    /** The slices the plan requires, in plan order: the table rows of the design, without the gate's own. */
    public static List<String> requiredSlices(String design) {
        var slices = new ArrayList<String>();
        for (var line : design.lines().toList()) {
            var row = ROW.matcher(line);
            if (row.find() && !row.group(2).contains(GATE_MARK) && !row.group(2).contains(DOCUMENTATION_MARK) && !slices.contains(row.group(1))) slices.add(row.group(1));
        }
        return List.copyOf(slices);
    }

    /** The slices the plan carries alongside every other (documentation): not judged by this gate, and named so that is not silent. */
    public static List<String> documentationSlices(String design) {
        var slices = new ArrayList<String>();
        for (var line : design.lines().toList()) {
            var row = ROW.matcher(line);
            if (row.find() && row.group(2).contains(DOCUMENTATION_MARK)) slices.add(row.group(1));
        }
        return List.copyOf(slices);
    }

    /** The test classes declared as evidence, by slice, from the sources of test classes (class name to source text). */
    public static Map<String, List<String>> evidence(Map<String, String> testSources) {
        var bySlice = new TreeMap<String, List<String>>(SliceGate::compareSlices);
        for (var source : testSources.entrySet()) {
            var tags = new TreeSet<String>();
            var matcher = TAG.matcher(source.getValue());
            while (matcher.find()) tags.add(matcher.group(1));
            for (var slice : tags) bySlice.computeIfAbsent(slice, k -> new ArrayList<>()).add(source.getKey());
        }
        bySlice.values().forEach(classes -> classes.sort(String::compareTo));
        return bySlice;
    }

    /**
     * The verdict: one failure per required slice with no evidence, per evidence class that did not run or is not green, and per tag naming a slice
     * the plan does not hold. Empty means the gate passed.
     */
    public static List<String> verify(List<String> required, Map<String, List<String>> evidence, Map<String, Result> results) {
        var failures = new ArrayList<String>();
        for (var slice : required) {
            var classes = evidence.getOrDefault(slice, List.of());
            if (classes.isEmpty()) {
                failures.add(slice + ": no executable evidence is declared (no test class carries @Tag(\"slice:" + slice + "\")), so its done-criteria are not present");
                continue;
            }
            for (var type : classes) {
                var result = results.get(type);
                if (result == null) failures.add(slice + ": " + type + " has no result: the test did not run");
                else if (!result.green()) failures.add(slice + ": " + type + " is not green (" + result.describe() + ")");
            }
        }
        for (var entry : evidence.entrySet())
            if (!required.contains(entry.getKey()))
                failures.add(entry.getKey() + ": " + String.join(", ", entry.getValue()) + " declare evidence for a slice the plan does not hold");
        return List.copyOf(failures);
    }

    static int compareSlices(String a, String b) {
        var pa = Pattern.compile("S(\\d+)([a-z]?)").matcher(a);
        var pb = Pattern.compile("S(\\d+)([a-z]?)").matcher(b);
        if (!pa.matches() || !pb.matches()) return a.compareTo(b);
        int n = Integer.compare(Integer.parseInt(pa.group(1)), Integer.parseInt(pb.group(1)));
        return n != 0 ? n : pa.group(2).compareTo(pb.group(2));
    }

    /** The test sources of a checkout: every Java file under a {@code src/test/java} directory, outside build output, by fully qualified class name. */
    public static Map<String, String> testSources(Path repository) {
        var sources = new LinkedHashMap<String, String>();
        var files = new ArrayList<Path>();
        visitCheckout(repository, file -> {
            if (file.getFileName().toString().endsWith(".java") && isTestSource(file)) files.add(file);
        });
        files.sort(Path::compareTo);
        try {
            for (var file : files) {
                var text = Files.readString(file, StandardCharsets.UTF_8);
                var name = file.getFileName().toString().replaceFirst("\\.java$", "");
                var pkg = PACKAGE.matcher(text);
                sources.put(pkg.find() ? pkg.group(1) + "." + name : name, text);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("cannot read the test sources under " + repository, e);
        }
        return sources;
    }

    private static boolean isTestSource(Path file) {
        var path = file.toString().replace('\\', '/');
        return path.contains("/src/test/java/") && !path.contains("/build/");
    }

    /**
     * Walk this checkout and skip nested tool worktrees and VCS metadata. Nested {@code .claude/worktrees} (and similar) carry their own
     * {@code build/test-results}; merging them would make the gate fail on stale skips and failures that are not of this tip. Directories are
     * pruned, not filtered after the fact, so a workstation with many nested worktrees stays fast.
     */
    private static void visitCheckout(Path repository, Consumer<Path> visitor) {
        try {
            Files.walkFileTree(repository, new SimpleFileVisitor<>() {
                @Override
                public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) {
                    var name = dir.getFileName() == null ? "" : dir.getFileName().toString();
                    if (name.equals(".git") || name.equals(".claude") || name.equals(".cursor")) return FileVisitResult.SKIP_SUBTREE;
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) {
                    visitor.accept(file);
                    return FileVisitResult.CONTINUE;
                }
            });
        } catch (IOException e) {
            throw new UncheckedIOException("cannot walk the checkout under " + repository, e);
        }
    }

    /** The JUnit results of a checkout, by class: every {@code TEST-<class>.xml} under a {@code build/test-results} directory. */
    public static Map<String, Result> results(Path repository) {
        var results = new LinkedHashMap<String, Result>();
        var files = new ArrayList<Path>();
        visitCheckout(repository, file -> {
            if (file.getFileName().toString().matches("TEST-.+\\.xml") && file.toString().replace('\\', '/').contains("/build/test-results/")) files.add(file);
        });
        files.sort(Path::compareTo);
        try {
            for (var file : files) {
                var suite = DocumentBuilderFactory.newInstance().newDocumentBuilder().parse(file.toFile()).getDocumentElement();
                var type = suite.getAttribute("name");
                var result = new Result(count(suite, "tests"), count(suite, "failures"), count(suite, "errors"), count(suite, "skipped"));
                // a class run by two tasks (or two lanes) is green only if every result of it is
                results.merge(type, result, (a, b) -> new Result(a.tests() + b.tests(), a.failures() + b.failures(), a.errors() + b.errors(), a.skipped() + b.skipped()));
            }
        } catch (IOException e) {
            throw new UncheckedIOException("cannot read the test results under " + repository, e);
        } catch (Exception e) {
            throw new IllegalStateException("a JUnit result is not readable: " + e.getMessage(), e);
        }
        return results;
    }

    private static int count(Element suite, String attribute) {
        var value = suite.getAttribute(attribute);
        return value.isEmpty() ? 0 : Integer.parseInt(value);
    }

    public static void main(String[] args) throws IOException {
        var options = new LinkedHashMap<String, String>();
        for (int i = 0; i < args.length; i += 2) {
            if (!args[i].startsWith("--") || i + 1 >= args.length) throw new IllegalArgumentException("usage: --design <file> --repository <root>");
            options.put(args[i].substring(2), args[i + 1]);
        }
        var design = Optional.ofNullable(options.get("design")).orElseThrow(() -> new IllegalArgumentException("--design <file> is required"));
        var repository = Path.of(Optional.ofNullable(options.get("repository")).orElseThrow(() -> new IllegalArgumentException("--repository <root> is required")));
        var plan = Files.readString(Path.of(design), StandardCharsets.UTF_8);
        var required = requiredSlices(plan);
        if (required.isEmpty()) throw new IllegalStateException("the design holds no slice table: " + design);
        var failures = verify(required, evidence(testSources(repository)), results(repository));
        documentationSlices(plan).forEach(d -> System.out.println("NOTE " + d + ": carried alongside every slice, no done-criteria of its own; verified by the documentation build, not by this gate"));
        failures.forEach(f -> System.out.println("FAIL " + f));
        System.out.println(failures.isEmpty() ? "slice gate: passed" : "slice gate: FAILED for " + failures.stream().map(f -> f.substring(0, f.indexOf(':'))).distinct().collect(Collectors.joining(", ")));
        if (!failures.isEmpty()) System.exit(1);
    }
}
