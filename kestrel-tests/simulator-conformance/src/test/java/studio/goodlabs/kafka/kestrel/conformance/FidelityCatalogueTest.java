// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.conformance;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;
import org.junit.jupiter.api.Test;

/** The fidelity catalogue is validated on every build, without Docker. */
class FidelityCatalogueTest {

    private static Path root() {
        Path dir = Path.of("").toAbsolutePath();
        while (dir != null && !Files.isDirectory(dir.resolve("docs/conformance"))) {
            dir = dir.getParent();
        }
        assertThat(dir).as("the repository root").isNotNull();
        return dir;
    }

    private static List<String> catalogue() throws IOException {
        return Files.readAllLines(root().resolve("docs/conformance/fidelity-catalogue.tsv"));
    }

    private static String advertised() throws IOException {
        return Files.readString(root().resolve("kestrel-backends/kfake/adapter/capability/capability.go"));
    }

    /** The text of a retained result, found by its path relative to the repository; null if there is none. */
    private static String retained(String relative) {
        try {
            Path file = root().resolve(relative);
            return Files.isRegularFile(file) ? Files.readString(file) : null;
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private static List<String> problems(List<String> lines) throws IOException {
        return FidelityCatalogue.problems(lines, advertised(), FidelityCatalogueTest::retained);
    }

    private static List<String> with(List<String> lines, int column, String to) {
        return with(lines, 1, column, to);
    }

    private static List<String> with(List<String> lines, int row, int column, String to) {
        List<String> changed = new ArrayList<>(lines);
        String[] c = changed.get(row).split("\t", -1);
        c[column] = to;
        changed.set(row, String.join("\t", c));
        return changed;
    }

    @Test
    void theCatalogueIsWellFormedAndEveryClaimHasTheEvidenceItNeeds() throws IOException {
        assertThat(problems(catalogue())).isEmpty();
    }

    @Test
    void aClaimBeyondUnverifiedWithoutARetainedResultIsRefused() throws IOException {
        // an Unverified scenario has no result: calling it Reproduced is a claim nobody produced
        List<String> lines = catalogue();
        int unverified = -1;
        for (int row = 1; row < lines.size(); row++) {
            if (lines.get(row).split("	", -1)[10].equals("Unverified")) {
                unverified = row;
                break;
            }
        }
        assertThat(unverified).as("the catalogue still has a scenario nobody has verified").isPositive();
        assertThat(problems(with(lines, unverified, 10, "Reproduced"))).anyMatch(p -> p.contains("claimed with no retained result"));
    }

    @Test
    void aClaimThatContradictsItsRetainedResultIsRefused() throws IOException {
        List<String> lines = catalogue();
        String[] first = lines.get(1).split("\t", -1);
        assertThat(first[10]).as("the first scenario has a retained result").isNotEqualTo("Unverified");
        String other = first[10].equals("Divergent") ? "Reproduced" : "Divergent";
        assertThat(problems(with(lines, 10, other))).anyMatch(p -> p.contains("the retained result says"));
    }

    @Test
    void aClaimPointedAtAnotherScenariosResultIsRefused() throws IOException {
        // a perfectly good result, but of a different scenario
        assertThat(withRetained("\"scenario\": \"produce.acked-durable\"", "\"scenario\": \"txn.commit-abort-visibility\""))
                .anyMatch(p -> p.contains("belongs to scenario txn.commit-abort-visibility"));
    }

    private List<String> withRetained(String from, String to) throws IOException {
        List<String> lines = catalogue();
        String path = lines.get(1).split("\t", -1)[11];
        String document = retained(path);
        assertThat(document).contains(from);
        return FidelityCatalogue.problems(lines, advertised(), p -> p.equals(path) ? document.replace(from, to) : retained(p));
    }

    @Test
    void aRetainedResultForAnotherKafkaReleaseClientOrBackendIsRefused() throws IOException {
        assertThat(withRetained("\"kafkaRelease\": \"3.9.2\"", "\"kafkaRelease\": \"4.0.0\"")).anyMatch(p -> p.contains("is for Kafka 4.0.0"));
        assertThat(withRetained("\"client\": \"kafka-clients 3.9.2\"", "\"client\": \"sarama 1.43.0\"")).anyMatch(p -> p.contains("used sarama 1.43.0"));
        assertThat(withRetained("\"backend\": \"kfake\"", "\"backend\": \"another-simulator\"")).anyMatch(p -> p.contains("another-simulator"));
    }

    @Test
    void aResultWhoseReferenceIsNotTheRealKafkaReferenceIsRefused() throws IOException {
        // both sides kfake: nothing was compared with real Kafka
        assertThat(withRetained("\"backend\": \"apache-kafka\"", "\"backend\": \"kfake\""))
                .anyMatch(p -> p.contains("not the real-Kafka reference apache-kafka"));
    }

    @Test
    void aResultWhoseSidesHaveTheWrongRolesIsRefused() throws IOException {
        assertThat(withRetained("\"role\": \"REFERENCE\"", "\"role\": \"SUBJECT\""))
                .anyMatch(p -> p.contains("reference side whose role is SUBJECT"));
        assertThat(withRetained("\"role\": \"SUBJECT\"", "\"role\": \"REFERENCE\""))
                .anyMatch(p -> p.contains("subject side whose role is REFERENCE"));
    }

    @Test
    void aResultForAnotherVariantIsRefused() throws IOException {
        assertThat(withRetained("\"variant\": \"default\"", "\"variant\": \"strict\""))
                .anyMatch(p -> p.contains("is for variant strict, not the claimed default"));
    }

    @Test
    void aResultThatRanWithAnotherClientConfigurationIsRefused() throws IOException {
        // acks=0 changes what "acknowledged" means: the evidence no longer supports the claim
        assertThat(withRetained("\"acks\": \"all\"", "\"acks\": \"0\""))
                .anyMatch(p -> p.contains("ran with client configuration") && p.contains("acks=0"));
    }

    @Test
    void aResultWhoseObservationsContradictItsVerdictIsRefused() throws IOException {
        // one side's recorded acked count no longer matches the other's or the expectation
        assertThat(withRetained("\"acked\": \"10\"", "\"acked\": \"999\""))
                .anyMatch(p -> p.contains("re-evaluate to") && p.contains("Reproduced"));
    }

    @Test
    void aResultWhoseStoredCauseDoesNotFollowFromItsRunsIsRefused() throws IOException {
        assertThat(withRetained("\"cause\": \"NONE\"", "\"cause\": \"REFERENCE_FAILED\""))
                .anyMatch(p -> p.contains("records cause REFERENCE_FAILED"));
    }

    @Test
    void aResultWithADuplicateMemberIsRefusedEvenWhenTheFirstValueIsNull() throws IOException {
        assertThat(withRetained("\"scenario\": \"produce.acked-durable\",", "\"scenario\": null, \"scenario\": \"produce.acked-durable\","))
                .anyMatch(p -> p.contains("duplicate member scenario"));
    }

    @Test
    void aResultThatIsNotWellFormedJsonIsRefusedNotMatchedByPattern() throws IOException {
        List<String> lines = catalogue();
        String path = lines.get(1).split("\t", -1)[11];
        String document = retained(path);
        // a field smuggled in outside its place must not satisfy the reader
        String misplaced = "{\"schema\": \"kestrel.conformance-result.v1\"} " + document;
        assertThat(FidelityCatalogue.problems(lines, advertised(), p -> misplaced)).anyMatch(p -> p.contains("not readable"));
        assertThat(FidelityCatalogue.problems(lines, advertised(), p -> document.replace("\"conforms\": true", "\"conforms\": \"true\"")))
                .anyMatch(p -> p.contains("not readable"));
    }

    @Test
    void aRetainedResultWhoseRunsDidNotPassOrWhoseVerdictDoesNotConformIsRefused() throws IOException {
        assertThat(withRetained("\"outcome\": \"PASSED\"", "\"outcome\": \"FAILED\"")).anyMatch(p -> p.contains("did not pass with a complete trace"));
        assertThat(withRetained("\"conforms\": true", "\"conforms\": false")).anyMatch(p -> p.contains("conforms=false"));
    }

    @Test
    void aRetainedResultThatIsNotAResultIsRefused() throws IOException {
        List<String> lines = catalogue();
        assertThat(FidelityCatalogue.problems(lines, advertised(), p -> "{}")).anyMatch(p -> p.contains("not readable"));
    }

    @Test
    void aCapabilityTheBackendDoesNotAdvertiseIsRefused() throws IOException {
        assertThat(problems(with(catalogue(), 4, "fault.invented.thing"))).anyMatch(p -> p.contains("fault.invented.thing"));
    }

    @Test
    void aDuplicateScenarioAndAnEmptyColumnAreRefused() throws IOException {
        List<String> twice = new ArrayList<>(catalogue());
        twice.add(twice.get(1));
        assertThat(problems(twice)).anyMatch(p -> p.contains("listed twice"));
        assertThat(problems(with(catalogue(), 8, ""))).anyMatch(p -> p.contains("witnesses is empty"));
    }

    @Test
    void anUnknownClassificationIsRefused() throws IOException {
        assertThat(problems(with(catalogue(), 10, "Probably fine"))).anyMatch(p -> p.contains("not a fidelity classification"));
    }

    private static final Function<String, String> NONE = path -> null;

    @Test
    void withNoRetainedResultsEveryNonUnverifiedClaimFails() throws IOException {
        List<String> claimed = new ArrayList<>(catalogue());
        claimed.set(1, String.join("\t", claimed.get(1).split("\t", -1)[0], "c", "baseline", "kfake", "-", "3.9", "kafka-clients", "none", "w", "i", "Divergent", "x.json", "-", "default", "-", "-"));
        assertThat(FidelityCatalogue.problems(claimed, advertised(), NONE)).anyMatch(p -> p.contains("no retained result"));
    }
}
