// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import org.junit.jupiter.api.Tag;

/**
 * The count generalisation (#525, S19b): the never-observed oracle is a count of responses reporting an error, {@code exactly 0}, and the partition request
 * window oracle is a count of requests naming a partition, bounded by a range. Each was judged on the cases of {@link CountEvidenceCases} before it was
 * replaced; the verdicts recorded then ({@code count-generalisation/verdicts-before.tsv}: passed, failed, or undecided, which is {@code Invalid}) are what the
 * generalised count gives, except for the cases below that the predecessors decided where they should not have, and which are now stricter.
 */
@Tag("slice:S19")
class CountGeneralisationEquivalenceTest {

    /**
     * Where the generalisation deliberately differs, with the verdict it replaces. Each is evidence the predecessor accepted although it did not prove the
     * claim: a response to a request the trace never observed may report the error (it cannot be attributed to an API), and a request identity that
     * occurs twice makes the requests of a scoped count unattributable. The count refuses both, as it already did for a named topic.
     */
    private static final Map<String, String> STRICTER = Map.of(
            "never\tn-error-in-an-unobserved-requests-response", "INVALID",
            "never\tn-error-unreported-response-to-an-unobserved-request", "INVALID",
            "window\tw-the-same-request-twice", "INVALID");

    private static List<String> recorded() throws Exception {
        try (var in = CountGeneralisationEquivalenceTest.class.getResourceAsStream("/count-generalisation/verdicts-before.tsv")) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8).lines().toList();
        }
    }

    private static String verdict(EvidenceAssertion oracle, Evidence evidence) {
        try {
            return oracle.evaluate(evidence).passed() ? "PASSED" : "FAILED";
        } catch (AssertionEvidenceException undecided) {
            return "INVALID";
        }
    }

    private static CountOracle never(int api, Integer error) {
        return error == null ? CountOracle.never(KafkaApiKey.of(api)) : CountOracle.neverReporting(KafkaApiKey.of(api), KafkaErrorCode.of(error));
    }

    /** The predecessor's bounds as the vocabulary states them: exactly, at most, at least or between. */
    private static CountOracle window(int api, int minimum, int maximum) {
        var a = KafkaApiKey.of(api);
        var requests = CountOracle.Target.REQUESTS;
        CountOracle count = maximum == Integer.MAX_VALUE ? new CountOracle(a, requests, Comparison.AT_LEAST, minimum, "before", "after")
                : minimum == maximum ? new CountOracle(a, requests, Comparison.EXACTLY, minimum, "before", "after")
                : minimum == 0 ? new CountOracle(a, requests, Comparison.AT_MOST, maximum, "before", "after")
                : CountOracle.between(a, requests, minimum, maximum, "before", "after");
        return count.onPartition(CountEvidenceCases.T0);
    }

    @Test
    void everyCaseOfTheNeverObservedClaimGivesTheVerdictItsPredecessorGaveOrIsDeliberatelyStricter() throws Exception {
        Map<String, String> before = new HashMap<>();
        recorded().stream().map(l -> l.split("\t")).filter(f -> f[0].equals("never")).forEach(f -> before.put(f[0] + "\t" + f[1], f[2]));
        int judged = 0;
        for (var c : CountEvidenceCases.never()) {
            String key = "never\t" + c.id();
            String expected = STRICTER.getOrDefault(key, before.get(key));
            assertEquals(expected, verdict(never(c.api(), c.error()), c.evidence()), c.id());
            judged++;
        }
        assertEquals(before.size(), judged, "every recorded case is judged");
    }

    @Test
    void everyCaseOfTheWindowedPartitionCountGivesTheVerdictItsPredecessorGaveOrIsDeliberatelyStricter() throws Exception {
        Map<String, String> before = new HashMap<>();
        recorded().stream().map(l -> l.split("\t")).filter(f -> f[0].equals("window")).forEach(f -> before.put(f[0] + "\t" + f[1], f[2]));
        int judged = 0;
        for (var c : CountEvidenceCases.windows()) {
            String key = "window\t" + c.id();
            String expected = STRICTER.getOrDefault(key, before.get(key));
            assertEquals(expected, verdict(window(c.api(), c.minimum(), c.maximum()), c.evidence()), c.id());
            judged++;
        }
        assertEquals(before.size(), judged, "every recorded case is judged");
    }

    @Test
    void theDeliberatelyStricterCasesAreTheOnlyOnesWhoseVerdictMoved() throws Exception {
        Set<String> moved = new TreeSet<>();
        for (var f : recorded().stream().map(l -> l.split("\t")).toList()) {
            if (f[0].equals("never")) {
                var c = CountEvidenceCases.never().stream().filter(x -> x.id().equals(f[1])).findFirst().orElseThrow();
                if (!verdict(never(c.api(), c.error()), c.evidence()).equals(f[2])) moved.add(f[0] + "\t" + f[1]);
            } else if (f[0].equals("window")) {
                var c = CountEvidenceCases.windows().stream().filter(x -> x.id().equals(f[1])).findFirst().orElseThrow();
                if (!verdict(window(c.api(), c.minimum(), c.maximum()), c.evidence()).equals(f[2])) moved.add(f[0] + "\t" + f[1]);
            }
        }
        assertEquals(new TreeSet<>(STRICTER.keySet()), moved);
        for (var key : STRICTER.keySet()) {
            var recordedVerdict = recorded().stream().filter(l -> l.startsWith(key + "\t")).map(l -> l.split("\t")[2]).findFirst().orElseThrow();
            assertEquals("PASSED", recordedVerdict, key + " was accepted by its predecessor and is now undecided, never the other way");
        }
    }

    private static String reads(EvidenceAssertion oracle) {
        return oracle.witnesses().stream().map(r -> r.name() + ":" + r.kind() + ":" + r.minimum()).collect(Collectors.joining(","));
    }

    private static List<String> needs(EvidenceAssertion oracle) {
        return oracle.requires().stream().map(r -> String.valueOf(r.id().value())).sorted().toList();
    }

    /**
     * What the successor reads and requires is what the predecessor did, with one addition for each absence claim: a trace of requests is read for
     * requests, so the backend must advertise that it observes them. The predecessor did not say so (and judged a trace that observed none as absence).
     */
    @Test
    void theCountReadsTheWitnessesAndRequiresTheCapabilitiesItsPredecessorDidAndTheRequestObservationItOmitted() throws Exception {
        int specs = 0;
        for (var f : recorded().stream().map(l -> l.split("\t", -1)).toList()) {
            if (f[0].equals("never-spec")) {
                var oracle = never(Integer.parseInt(f[1]), f[2].equals("null") ? null : Integer.valueOf(f[2]));
                assertEquals(f[3], reads(oracle));
                var expected = new ArrayList<>(List.of(f[4].split(",")));
                expected.removeIf(String::isEmpty);
                expected.add(ObservationCapabilities.REQUEST_OBSERVED.value());
                if (f[2].equals("null")) {
                    // no error filter: a count of requests needs the request events and nothing about responses
                    assertEquals(expected.stream().sorted().toList(), needs(oracle), f[1] + " " + f[2]);
                } else {
                    // an error filter counts responses, and a request-to-response attribution needs the request events too
                    assertEquals(expected.stream().sorted().toList(), needs(oracle), f[1] + " " + f[2] + " (the predecessor omitted the request events)");
                    assertTrue(needs(oracle).contains(ObservationCapabilities.RESPONSE_ERRORS.value()));
                }
                specs++;
            } else if (f[0].equals("window-spec")) {
                var oracle = window(Integer.parseInt(f[1]), Integer.parseInt(f[2]), Integer.parseInt(f[3]));
                assertEquals(f[4], reads(oracle));
                assertEquals(List.of(f[5].split(",")), needs(oracle), "the windowed partition count requires what its predecessor did");
                specs++;
            }
        }
        assertEquals(CountEvidenceCases.NEVER_SPECS.length + CountEvidenceCases.WINDOW_SPECS.length, specs);
    }

    @Test
    void aRangeIsCanonicalSoThatOneClaimHasOneRepresentation() {
        var produce = KafkaApiKey.of(0);
        var requests = CountOracle.Target.REQUESTS;
        assertThrows(IllegalArgumentException.class, () -> CountOracle.between(produce, requests, 3, 3, "a", "b"), "exactly states a single value");
        assertThrows(IllegalArgumentException.class, () -> CountOracle.between(produce, requests, 0, 3, "a", "b"), "at most states a bound from zero");
        assertThrows(IllegalArgumentException.class, () -> CountOracle.between(produce, requests, 4, 3, "a", "b"), "the bounds are ordered");
        assertThrows(IllegalArgumentException.class, () -> new CountOracle(produce, requests, Comparison.EXACTLY, 1).onPartition(CountEvidenceCases.T0)
                .reportingError(KafkaErrorCode.of(7)), "only responses report an error");
        assertThrows(IllegalArgumentException.class, () -> CountOracle.neverReporting(produce, KafkaErrorCode.of(7)).onPartition(CountEvidenceCases.T0),
                "a partition scope counts requests");
        assertEquals("request count of API 0 on t-0 is between 1 and 5 after a through b",
                CountOracle.between(produce, requests, 1, 5, "a", "b").onPartition(CountEvidenceCases.T0).name());
        assertEquals("response count of API 0 reporting error 7 is exactly 0", CountOracle.neverReporting(produce, KafkaErrorCode.of(7)).name());
    }

    /** What a count that cannot be decided is, and is not: the interval of what the cut and unreported responses might hold against the claim. */
    @Test
    void anErrorCountIsDecidedOnlyWhenEveryValueTheUnreportedResponsesAllowGivesTheSameVerdict() {
        var produce = KafkaApiKey.of(0);
        // one response shows the error, one does not say: "at least one" holds whatever the second holds, "exactly one" does not
        var evidence = new CountEvidenceCases.Trace().request("r1", 0).request("r2", 0).response("r1", 0, CountEvidenceCases.TIMED_OUT).unreported("r2", null).evidence();
        var error = KafkaErrorCode.of(CountEvidenceCases.TIMED_OUT);
        assertEquals("PASSED", verdict(new CountOracle(produce, CountOracle.Target.RESPONSES, Comparison.AT_LEAST, 1).reportingError(error), evidence));
        assertEquals("INVALID", verdict(new CountOracle(produce, CountOracle.Target.RESPONSES, Comparison.EXACTLY, 1).reportingError(error), evidence));
        assertEquals("FAILED", verdict(new CountOracle(produce, CountOracle.Target.RESPONSES, Comparison.EXACTLY, 3).reportingError(error), evidence));
        assertEquals("INVALID", verdict(new CountOracle(produce, CountOracle.Target.RESPONSES, Comparison.AT_MOST, 1).reportingError(error), evidence));
        assertEquals("FAILED", verdict(new CountOracle(produce, CountOracle.Target.RESPONSES, Comparison.AT_MOST, 0).reportingError(error), evidence));
        assertEquals("PASSED", verdict(CountOracle.between(produce, CountOracle.Target.RESPONSES, 1, 2, "", "").reportingError(error), evidence));
        assertEquals("INVALID", verdict(CountOracle.between(produce, CountOracle.Target.RESPONSES, 2, 3, "", "").reportingError(error), evidence));
    }
}
