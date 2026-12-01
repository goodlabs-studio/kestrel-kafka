// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.outcome;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;

/**
 * A structured, deterministic report of a run's result and a summary of the evidence behind it (D7-18): JSON, schema
 * {@code kestrel.run-report.v1} (before #205, {@code kestrel.evidence.v1} and "evidence export"), the same result giving the
 * same text. It has the outcome, the {@code verdictAssertions} of a pass or a failure and, kept apart, the
 * {@code diagnosticAssertions} a cancelled or infrastructure-error run had decided (never a verdict), what became of each step,
 * the variant that ran, the definition and execution provenance the caller supplied, and a summary of the evidence with its
 * source. It states what the run did not know as plainly as what it did: a run without a complete trace reports
 * {@code "evidence":null}. It is NOT the evidence: it never contains event bodies or witness values (see {@link EvidenceSummary}),
 * so a witness summary says a witness was taken and what it guaranteed, never what it held. It is a bounded summary, not raw evidence. Opt-in typed terminal evidence is separately retained by the remote host;
 * this report is not an archive of that evidence and neither surface promises durable storage.
 */
public final class EvidenceExport {

    /** The schema this report has. */
    public static final String SCHEMA = "kestrel.run-report.v1";

    private EvidenceExport() {}

    /**
     * What the report says of where the run came from: the caller's own statements (the definition's digest and the parameters it
     * was bound to, the backend it executed on and a version only when one was reported), never invented here and never a secret.
     */
    public record Provenance(String definitionDigest, int schemaVersion, String name, String revision, Map<String, String> parameters,
            List<String> requiredCapabilities, String backend, java.util.Optional<String> implementationVersion) {
        public Provenance {
            parameters = Map.copyOf(parameters);
            requiredCapabilities = List.copyOf(requiredCapabilities);
        }
    }

    public static String toJson(ScenarioResult result) {
        return toJson(result, null);
    }

    /** The report of {@code result}; {@code provenance} may be null, and the report then says {@code "provenance":null}. */
    public static String toJson(ScenarioResult result, Provenance provenance) {
        StringBuilder out = new StringBuilder("{");
        out.append("\"schema\":").append(text(SCHEMA)).append(',');
        out.append("\"evidenceScope\":\"summary\",");
        out.append("\"provenance\":").append(provenance == null ? "null" : provenance(provenance)).append(',');
        out.append("\"outcome\":").append(outcome(result.outcome())).append(',');
        out.append("\"variant\":").append(result.selection().map(selection -> text(selection.variant())).orElse("null")).append(',');
        out.append("\"steps\":[").append(result.steps().stream().map(EvidenceExport::step).collect(Collectors.joining(","))).append("],");
        out.append("\"evidence\":").append(result.evidence().map(EvidenceExport::evidence).orElse("null"));
        return out.append('}').toString();
    }

    private static String provenance(Provenance p) {
        String parameters = p.parameters().entrySet().stream().sorted(Map.Entry.comparingByKey())
                .map(e -> text(e.getKey()) + ":" + text(e.getValue())).collect(Collectors.joining(",", "{", "}"));
        String capabilities = p.requiredCapabilities().stream().sorted().map(EvidenceExport::text).collect(Collectors.joining(",", "[", "]"));
        return "{\"definition\":{\"digest\":" + text(p.definitionDigest()) + ",\"schemaVersion\":" + p.schemaVersion()
                + ",\"name\":" + text(p.name()) + ",\"revision\":" + text(p.revision()) + ",\"parameters\":" + parameters
                + ",\"requiredCapabilities\":" + capabilities + "},\"execution\":{\"backend\":" + text(p.backend())
                + ",\"implementationVersion\":" + p.implementationVersion().map(EvidenceExport::text).orElse("null") + "}}";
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
        out.append(",\"verdictAssertions\":").append(assertions(verdict));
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
        return "{\"source\":\"the trace the backend completed when the session closed; witnesses read through the session\",\"witnessValues\":\"omitted\",\"trace\":{\"complete\":" + trace.complete() + ",\"events\":" + trace.events() + ",\"firstSequence\":" + trace.firstSequence()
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
