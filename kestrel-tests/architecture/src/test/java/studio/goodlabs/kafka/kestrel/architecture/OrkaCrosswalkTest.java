package studio.goodlabs.kafka.kestrel.architecture;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/**
 * #248: {@code docs/conformance/orka-crosswalk.tsv} classifies every case of ORKA's operational resilience catalogue
 * against what KESTREL owns. It is a claim about the repository, so it is checked here, offline, and cannot drift
 * silently: an identifier outside the snapshot, a capability KESTREL does not advertise, a "supported" claim with a gap
 * or an unsupported one without, and a fidelity result nobody produced all fail the build.
 */
class OrkaCrosswalkTest {

    private static final List<String> HEADER = List.of(
            "orka_id", "orka_status", "scenario_ids", "category", "ownership", "mechanism", "kafka_requirement",
            "kestrel_capabilities", "kfake", "real_kafka", "fidelity", "realism", "gap");

    private static final Set<String> OWNERSHIP = Set.of("generic", "composable", "orka-only", "inapplicable");
    private static final Set<String> MECHANISM = Set.of(
            "client-side", "wire-loss", "synthetic-broker-response", "broker-state", "topology", "transport", "none");
    private static final Set<String> KFAKE = Set.of("supported", "partial", "unsupported", "not-applicable");
    private static final Set<String> STATUS = Set.of("COVERED", "PARTIAL", "MISSING", "UNSUPPORTED");
    private static final Set<String> REALISM = Set.of("realistic", "adversarial", "not-comparable");
    /** The snapshot the crosswalk was written against: cases per category (255 in all). */
    private static final Map<String, Integer> CATEGORIES = new TreeMap<>(Map.ofEntries(
            Map.entry("N", 20), Map.entry("G", 20), Map.entry("T", 20), Map.entry("C", 20), Map.entry("B", 19),
            Map.entry("L", 18), Map.entry("X", 18), Map.entry("F", 16), Map.entry("P", 16), Map.entry("I", 14),
            Map.entry("M", 14), Map.entry("Z", 14), Map.entry("S", 12), Map.entry("Q", 12), Map.entry("V", 12),
            Map.entry("H", 10)));
    private static final Map<String, Integer> STATUSES = Map.of("COVERED", 27, "PARTIAL", 77, "MISSING", 119, "UNSUPPORTED", 32);
    private static final Pattern ID = Pattern.compile("[A-Z]-\\d{2}");
    private static final Pattern CAPABILITY = Pattern.compile("[a-z]+(\\.[a-z0-9-]+)+");

    private static Path root() {
        Path dir = Path.of("").toAbsolutePath();
        while (dir != null && !Files.isDirectory(dir.resolve("docs/conformance"))) {
            dir = dir.getParent();
        }
        assertThat(dir).as("the repository root, found from the working directory").isNotNull();
        return dir;
    }

    /** Every problem of the crosswalk, given the text of the file that says what the backend advertises. */
    static List<String> problems(List<String> lines, String advertisedSource) {
        List<String> problems = new ArrayList<>();
        if (lines.isEmpty() || !HEADER.equals(List.of(lines.get(0).split("\t", -1)))) {
            return List.of("the header is not the expected one");
        }
        Set<String> seen = new HashSet<>();
        Map<String, Integer> perCategory = new TreeMap<>();
        Map<String, Integer> perStatus = new TreeMap<>();
        for (String line : lines.subList(1, lines.size())) {
            String[] c = line.split("\t", -1);
            if (c.length != HEADER.size()) {
                problems.add("a row with " + c.length + " columns: " + line);
                continue;
            }
            String id = c[0];
            if (!ID.matcher(id).matches() || !CATEGORIES.containsKey(id.substring(0, 1))
                    || Integer.parseInt(id.substring(2)) < 1
                    || Integer.parseInt(id.substring(2)) > CATEGORIES.get(id.substring(0, 1))) {
                problems.add(id + ": not an identifier of the ORKA catalogue snapshot");
                continue;
            }
            if (!seen.add(id)) {
                problems.add(id + ": listed twice");
            }
            perCategory.merge(id.substring(0, 1), 1, Integer::sum);
            perStatus.merge(c[1], 1, Integer::sum);
            require(problems, id, "orka_status", c[1], STATUS);
            if (!c[3].equals(id.substring(0, 1))) {
                problems.add(id + ": category " + c[3] + " does not match the identifier");
            }
            require(problems, id, "ownership", c[4], OWNERSHIP);
            require(problems, id, "mechanism", c[5], MECHANISM);
            require(problems, id, "kfake", c[8], KFAKE);
            require(problems, id, "realism", c[11], REALISM);
            if (c[6].isBlank()) {
                problems.add(id + ": no Kafka requirement is stated");
            }
            if (!c[2].isEmpty()) {
                for (String scenario : c[2].split(",")) {
                    if (!scenario.startsWith("resilience-")) {
                        problems.add(id + ": " + scenario + " is not an executable ORKA resilience scenario id");
                    }
                }
            }
            boolean ours = c[4].equals("generic") || c[4].equals("composable");
            if (ours) {
                if (c[8].equals("not-applicable")) {
                    problems.add(id + ": KESTREL owns it, so its kfake support cannot be not-applicable");
                }
                if (!c[9].equals("no-fixture")) {
                    problems.add(id + ": real_kafka is " + c[9] + ", but no real-Kafka fixture exists to run it against");
                }
                if (!c[10].equals("Unverified")) {
                    problems.add(id + ": fidelity " + c[10] + " claimed with no comparison result behind it");
                }
                if (c[5].equals("none")) {
                    problems.add(id + ": a Kafka requirement owned by KESTREL must name its injection mechanism");
                }
            } else {
                if (!c[8].equals("not-applicable") || !c[9].equals("not-applicable") || !c[10].equals("Inapplicable")
                        || !c[7].equals("-") || !c[5].equals("none")) {
                    problems.add(id + ": ORKA-owned or inapplicable, so no KESTREL capability, mechanism or support is claimed");
                }
            }
            boolean hasGap = !c[12].equals("-");
            if (c[8].equals("supported") && hasGap) {
                problems.add(id + ": supported on kfake, yet a gap is recorded");
            }
            if ((c[8].equals("partial") || c[8].equals("unsupported")) && !hasGap) {
                problems.add(id + ": " + c[8] + " on kfake, so the exact gap must be named");
            }
            if (c[8].equals("supported") && c[7].equals("-")) {
                problems.add(id + ": supported on kfake with no capability that proves it");
            }
            if (!c[7].equals("-")) {
                for (String capability : c[7].split(" ")) {
                    if (!CAPABILITY.matcher(capability).matches()) {
                        problems.add(id + ": malformed capability id " + capability);
                    } else if (!advertisedSource.contains("\"" + capability + "\"")) {
                        problems.add(id + ": " + capability + " is not a capability of the kfake backend");
                    }
                }
            }
        }
        if (!perCategory.equals(CATEGORIES)) {
            problems.add("cases per category " + perCategory + " are not the snapshot's " + CATEGORIES);
        }
        if (!perStatus.equals(new TreeMap<>(STATUSES))) {
            problems.add("ORKA statuses " + perStatus + " are not the snapshot's " + new TreeMap<>(STATUSES));
        }
        return problems;
    }

    private static void require(List<String> problems, String id, String column, String value, Set<String> allowed) {
        if (!allowed.contains(value)) {
            problems.add(id + ": " + column + " '" + value + "' is not one of " + allowed);
        }
    }

    private static List<String> crosswalk() throws IOException {
        return Files.readAllLines(root().resolve("docs/conformance/orka-crosswalk.tsv"));
    }

    private static String advertised() throws IOException {
        return Files.readString(root().resolve("kestrel-backends/kfake/adapter/capability/capability.go"));
    }

    @Test
    void theCrosswalkIsConsistentWithTheSnapshotAndWithWhatTheBackendAdvertises() throws IOException {
        assertThat(problems(crosswalk(), advertised())).isEmpty();
    }

    @Test
    void theHumanReadableNoteNamesTheSnapshotItWasWrittenAgainst() throws IOException {
        String note = Files.readString(root().resolve("docs/conformance/orka-crosswalk.md"));
        assertThat(note).contains("51b49d5c64b916a580f130fbb2d1c3e14bda5551").contains("255");
    }

    private List<String> mutated(String column, String from, String to) throws IOException {
        List<String> lines = new ArrayList<>(crosswalk());
        for (int i = 1; i < lines.size(); i++) {
            String[] c = lines.get(i).split("\t", -1);
            if (c[HEADER.indexOf(column)].equals(from)) {
                c[HEADER.indexOf(column)] = to;
                lines.set(i, String.join("\t", c));
                return lines;
            }
        }
        throw new AssertionError("no row with " + column + "=" + from);
    }

    @Test
    void anIdentifierThatIsNotInTheSnapshotIsRefused() throws IOException {
        assertThat(problems(mutated("orka_id", "N-01", "N-99"), advertised())).anyMatch(p -> p.contains("N-99"));
        assertThat(problems(mutated("orka_id", "N-01", "W-01"), advertised())).anyMatch(p -> p.contains("W-01"));
    }

    @Test
    void aRowDroppedOrDuplicatedIsRefused() throws IOException {
        List<String> dropped = new ArrayList<>(crosswalk());
        dropped.remove(5);
        assertThat(problems(dropped, advertised())).isNotEmpty();
        List<String> twice = new ArrayList<>(crosswalk());
        twice.add(twice.get(5));
        assertThat(problems(twice, advertised())).anyMatch(p -> p.contains("listed twice"));
    }

    @Test
    void aCapabilityTheBackendDoesNotAdvertiseIsRefused() throws IOException {
        assertThat(problems(mutated("kestrel_capabilities", "fault.connection.refuse", "fault.connection.invented"), advertised()))
                .anyMatch(p -> p.contains("fault.connection.invented"));
    }

    @Test
    void aSupportedClaimWithAGapAndAnUnsupportedOneWithoutAreRefused() throws IOException {
        assertThat(problems(mutated("gap", "broker-restart-not-modelled", "-"), advertised()))
                .anyMatch(p -> p.contains("exact gap must be named"));
        assertThat(problems(mutated("kfake", "supported", "partial"), advertised()))
                .anyMatch(p -> p.contains("exact gap must be named"));
    }

    @Test
    void aFidelityResultNobodyProducedIsRefused() throws IOException {
        assertThat(problems(mutated("fidelity", "Unverified", "Reproduced"), advertised()))
                .anyMatch(p -> p.contains("claimed with no comparison result"));
    }

    @Test
    void anOrkaOwnedCaseCannotClaimKestrelSupport() throws IOException {
        assertThat(problems(mutated("kfake", "not-applicable", "supported"), advertised()))
                .anyMatch(p -> p.contains("ORKA-owned or inapplicable"));
    }

    @Test
    void aRowWithTheWrongNumberOfColumnsIsRefused() throws IOException {
        List<String> lines = new ArrayList<>(crosswalk());
        lines.set(3, lines.get(3) + "\textra");
        assertThat(problems(lines, advertised())).anyMatch(p -> p.contains("columns"));
    }
}
