package studio.goodlabs.kafka.kestrel.domain.outcome;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;

/**
 * A structured, deterministic export of a run's result and the evidence behind it (D7-18): JSON, schema
 * {@code kestrel.evidence.v1}, the same result giving the same text. It has the outcome and the reasoning of every
 * assertion, what became of each step, the variant that ran and a summary of the evidence with its provenance. It states
 * what the run did not know as plainly as what it did: a run without a complete trace exports {@code "evidence":null}, and an
 * assertion carried by a {@code Cancelled} or {@code InfrastructureError} is listed under {@code diagnosticAssertions}, never as a
 * verdict. It never contains event bodies or witness values (see {@link EvidenceSummary}).
 */
public final class EvidenceExport {

    /** The schema this export has. */
    public static final String SCHEMA = "kestrel.evidence.v1";

    private EvidenceExport() {}

    public static String toJson(ScenarioResult result) {
        StringBuilder out = new StringBuilder("{");
        out.append("\"schema\":").append(text(SCHEMA)).append(',');
        out.append("\"outcome\":").append(outcome(result.outcome())).append(',');
        out.append("\"variant\":").append(result.selection().map(selection -> text(selection.variant())).orElse("null")).append(',');
        out.append("\"steps\":[").append(result.steps().stream().map(EvidenceExport::step).collect(Collectors.joining(","))).append("],");
        out.append("\"evidence\":").append(result.evidence().map(EvidenceExport::evidence).orElse("null"));
        return out.append('}').toString();
    }

    private static String outcome(ScenarioOutcome outcome) {
        StringBuilder out = new StringBuilder("{\"kind\":").append(text(outcome.status().name()));
        List<AssertionResult> verdict = List.of();
        List<AssertionResult> diagnostic = List.of();
        if (outcome instanceof ScenarioOutcome.Passed passed) {
            verdict = passed.assertions();
        } else if (outcome instanceof ScenarioOutcome.Failed failed) {
            out.append(",\"reason\":").append(text(failed.reason().name())).append(",\"detail\":").append(text(failed.detail()));
            verdict = failed.assertions();
        } else if (outcome instanceof ScenarioOutcome.Unsupported unsupported) {
            out.append(",\"stage\":").append(text(unsupported.stage().name())).append(",\"detail\":").append(text(unsupported.detail()));
            out.append(",\"missing\":[").append(unsupported.missing().stream().map(CapabilityId::value).sorted().map(EvidenceExport::text)
                    .collect(Collectors.joining(","))).append(']');
        } else if (outcome instanceof ScenarioOutcome.Inapplicable inapplicable) {
            out.append(",\"detail\":").append(text(inapplicable.detail()));
        } else if (outcome instanceof ScenarioOutcome.Invalid invalid) {
            out.append(",\"detail\":").append(text(invalid.detail()));
        } else if (outcome instanceof ScenarioOutcome.Cancelled cancelled) {
            out.append(",\"detail\":").append(text(cancelled.detail()));
            diagnostic = cancelled.assertions();
        } else if (outcome instanceof ScenarioOutcome.InfrastructureError error) {
            out.append(",\"detail\":").append(text(error.detail()));
            diagnostic = error.assertions();
        }
        out.append(",\"assertions\":").append(assertions(verdict));
        out.append(",\"diagnosticAssertions\":").append(assertions(diagnostic));
        return out.append('}').toString();
    }

    private static String assertions(List<AssertionResult> results) {
        return results.stream()
                .map(r -> "{\"name\":" + text(r.assertion()) + ",\"passed\":" + r.passed() + ",\"detail\":" + text(r.detail()) + "}")
                .collect(Collectors.joining(",", "[", "]"));
    }

    private static String step(StepResult step) {
        return "{\"path\":" + text(step.path()) + ",\"kind\":" + text(step.kind()) + ",\"status\":" + text(step.status().name())
                + ",\"detail\":" + text(step.detail()) + "}";
    }

    private static String evidence(EvidenceSummary evidence) {
        EvidenceSummary.TraceSummary trace = evidence.trace();
        String byType = trace.byType().entrySet().stream().map((Map.Entry<String, Integer> e) -> text(e.getKey()) + ":" + e.getValue())
                .collect(Collectors.joining(",", "{", "}"));
        String witnesses = evidence.witnesses().stream()
                .map(w -> "{\"name\":" + text(w.name()) + ",\"kind\":" + text(w.kind()) + ",\"answer\":" + text(w.answer())
                        + ",\"guarantee\":" + text(w.guarantee()) + ",\"frontier\":" + (w.frontier().isPresent() ? Long.toString(w.frontier().getAsLong()) : "null")
                        + ",\"provenance\":" + text(w.provenance()) + "}")
                .collect(Collectors.joining(",", "[", "]"));
        return "{\"trace\":{\"complete\":" + trace.complete() + ",\"events\":" + trace.events() + ",\"firstSequence\":" + trace.firstSequence()
                + ",\"lastSequence\":" + trace.lastSequence() + ",\"byType\":" + byType + "},\"witnesses\":" + witnesses + "}";
    }

    /** A JSON string: quotes and backslashes escaped, control characters as \\u00XX or their short form, everything else as it is. */
    static String text(String value) {
        StringBuilder out = new StringBuilder("\"");
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '"':
                    out.append("\\\"");
                    break;
                case '\\':
                    out.append("\\\\");
                    break;
                case '\n':
                    out.append("\\n");
                    break;
                case '\r':
                    out.append("\\r");
                    break;
                case '\t':
                    out.append("\\t");
                    break;
                default:
                    if (c < 0x20) {
                        out.append(String.format("\\u%04x", (int) c));
                    } else {
                        out.append(c);
                    }
            }
        }
        return out.append('"').toString();
    }
}
