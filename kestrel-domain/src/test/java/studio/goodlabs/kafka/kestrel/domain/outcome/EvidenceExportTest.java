// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.outcome;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.event.EventId;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * D7-18: a structured, deterministic export of what a run established and on what evidence: the outcome and the reasoning
 * of every assertion, what became of each step, and a summary of the evidence (the trace and every witness with its
 * provenance). It states what the run knew and what it did not: an unsupported or unavailable witness is shown as such,
 * and an incomplete trace says so.
 */
class EvidenceExportTest {

    private static final Instant T0 = Instant.parse("2026-11-20T10:00:00Z");
    private static final TopicPartition TP = new TopicPartition("t", 0);

    private static ScenarioEvent request(long seq, String id) {
        return new ScenarioEvent.RequestObserved(new EventId("e" + seq), seq, T0, new RequestId(id), KnownKafkaIds.PRODUCE, (short) 9, 0,
                List.of(), false, Optional.empty(), Optional.empty(), Optional.empty(), OptionalInt.empty(), false, Optional.empty());
    }

    private static StateSnapshot offsets(StateAnswer answer, OptionalLong frontier) {
        return new StateSnapshot(new StateQuery.PartitionOffsets(Set.of(TP)), answer, frontier,
                frontier.isPresent() ? ConsistencyGuarantee.AT_LEAST_FRONTIER : ConsistencyGuarantee.UNORDERED, "kfake internal state");
    }

    @Test
    void theSummaryCountsTheTraceByEventTypeAndStatesEveryWitnessWithItsAnswerGuaranteeFrontierAndProvenance() {
        List<ScenarioEvent> trace = List.of(request(1, "a"), request(2, "b"));
        Map<String, StateSnapshot> witnesses = new java.util.LinkedHashMap<>();
        witnesses.put("end", offsets(new StateAnswer.Present(new StateValue.PartitionOffsetsValue(
                Map.of(TP, new StateValue.PartitionOffset(0, 2, OptionalLong.empty())))), OptionalLong.of(2)));
        witnesses.put("later", offsets(new StateAnswer.Unavailable("moving"), OptionalLong.empty()));

        EvidenceSummary summary = EvidenceSummary.of(true, trace, witnesses);

        assertThat(summary.trace().complete()).isTrue();
        assertThat(summary.trace().events()).isEqualTo(2);
        assertThat(summary.trace().firstSequence()).isEqualTo(1);
        assertThat(summary.trace().lastSequence()).isEqualTo(2);
        assertThat(summary.trace().byType()).containsExactly(Map.entry("RequestObserved", 2));
        assertThat(summary.witnesses()).extracting(EvidenceSummary.WitnessSummary::name).containsExactly("end", "later");
        assertThat(summary.witnesses().get(0)).satisfies(w -> {
            assertThat(w.kind()).isEqualTo("partition-offsets");
            assertThat(w.answer()).isEqualTo("present");
            assertThat(w.guarantee()).isEqualTo("at-least-frontier");
            assertThat(w.frontier()).hasValue(2);
            assertThat(w.provenance()).isEqualTo("kfake internal state");
        });
        assertThat(summary.witnesses().get(1).answer()).as("unavailable is shown as unavailable, never as an empty state").isEqualTo("unavailable");
    }

    @Test
    void anEmptyTraceHasNoSequencesAndAnIncompleteOneSaysSo() {
        EvidenceSummary summary = EvidenceSummary.of(false, List.of(), Map.of());

        assertThat(summary.trace().complete()).isFalse();
        assertThat(summary.trace().events()).isZero();
        assertThat(summary.trace().firstSequence()).isZero();
        assertThat(summary.trace().lastSequence()).isZero();
    }

    @Test
    void theExportIsDeterministicJsonWithTheOutcomeTheAssertionReasoningTheStepsAndTheEvidence() {
        EvidenceSummary summary = EvidenceSummary.of(true, List.of(request(1, "a")), Map.of());
        ScenarioResult result = new ScenarioResult(
                new ScenarioOutcome.Failed(FailureReason.ASSERTION_FAILED,
                        List.of(AssertionResult.pass("no loss"), AssertionResult.fail("order \"kept\"", "saw 3\nexpected 2")),
                        "assertions failed"),
                Optional.empty(),
                List.of(new StepResult("1", "witness", StepStatus.COMPLETED, ""), new StepResult("2", "wait-for", StepStatus.NOT_REACHED, "the run ended")),
                Optional.of(summary));

        String json = EvidenceExport.toJson(result);

        assertThat(json).isEqualTo("{\"schema\":\"kestrel.run-report.v1\",\"evidenceScope\":\"summary\",\"provenance\":null,"
                + "\"outcome\":{\"kind\":\"FAILED\",\"reason\":\"ASSERTION_FAILED\",\"detail\":\"assertions failed\","
                + "\"verdictAssertions\":[{\"name\":\"no loss\",\"passed\":true,\"detail\":\"\"},"
                + "{\"name\":\"order \\\"kept\\\"\",\"passed\":false,\"detail\":\"saw 3\\nexpected 2\"}],\"diagnosticAssertions\":[]},"
                + "\"variant\":null,"
                + "\"steps\":[{\"path\":\"1\",\"kind\":\"witness\",\"status\":\"COMPLETED\",\"detail\":\"\"},"
                + "{\"path\":\"2\",\"kind\":\"wait-for\",\"status\":\"NOT_REACHED\",\"detail\":\"the run ended\"}],"
                + "\"evidence\":{\"source\":\"the trace the backend completed when the session closed; witnesses read through the session\","
                + "\"witnessValues\":\"omitted\","
                + "\"trace\":{\"complete\":true,\"events\":1,\"firstSequence\":1,\"lastSequence\":1,\"byType\":{\"RequestObserved\":1}},"
                + "\"witnesses\":[]}}");
        assertThat(EvidenceExport.toJson(result)).as("the same result exports the same text").isEqualTo(json);
    }

    @Test
    void aRunThatNeverCompletedItsTraceExportsNullEvidenceNotAnEmptyOne() {
        ScenarioResult result = new ScenarioResult(new ScenarioOutcome.InfrastructureError("the stream was lost",
                List.of(AssertionResult.pass("decided before"))), Optional.empty(), List.of(), Optional.empty());

        String json = EvidenceExport.toJson(result);

        assertThat(json).contains("\"kind\":\"ERROR\"").contains("\"evidence\":null")
                .contains("\"diagnosticAssertions\":[{\"name\":\"decided before\",\"passed\":true,\"detail\":\"\"}]")
                .contains("\"verdictAssertions\":[]");
    }

    @Test
    void theReportStatesTheDefinitionAndExecutionProvenanceInOneFixedOrderAndNeverAnythingTheCallerDidNotGive() {
        ScenarioResult result = new ScenarioResult(new ScenarioOutcome.Cancelled("stopped"), Optional.empty());
        EvidenceExport.Provenance provenance = new EvidenceExport.Provenance("sha-256:ab", 1, "n\"x", "rev-7",
                Map.of("b", "2", "a", "1"), List.of("z.cap", "a.cap"), "kfake", Optional.empty());

        String json = EvidenceExport.toJson(result, provenance);

        assertThat(json).contains("\"provenance\":{\"definition\":{\"digest\":\"sha-256:ab\",\"schemaVersion\":1,\"name\":\"n\\\"x\","
                + "\"revision\":\"rev-7\",\"parameters\":{\"a\":\"1\",\"b\":\"2\"},\"requiredCapabilities\":[\"a.cap\",\"z.cap\"]},"
                + "\"execution\":{\"backend\":\"kfake\",\"implementationVersion\":null}}");
        assertThat(EvidenceExport.toJson(result, new EvidenceExport.Provenance("sha-256:ab", 1, "n\"x", "rev-7",
                Map.of("a", "1", "b", "2"), List.of("a.cap", "z.cap"), "kfake", Optional.of("1.2"))))
                .contains("\"implementationVersion\":\"1.2\"");
    }

    @Test
    void controlCharactersAndNonAsciiTextAreEscapedSoTheExportIsAlwaysValidJson() {
        ScenarioResult result = new ScenarioResult(new ScenarioOutcome.Invalid("tab\there \u0001 and é and \\ and /"), Optional.empty());

        String json = EvidenceExport.toJson(result);

        assertThat(json).contains("tab\\there \\u0001 and é and \\\\ and /");
        assertThat(json.chars().filter(c -> c < 0x20).count()).as("no raw control character").isZero();
    }
}
