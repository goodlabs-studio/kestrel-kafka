// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.conformance;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * The structured result of one comparison (schema {@code kestrel.conformance-result.v1}): both run records with their
 * provenance, the verdict and why. Written on a pass and on a failure alike, so the evidence of a divergence survives
 * the build that reported it.
 */
public final class ConformanceReport {

    private ConformanceReport() {}

    public static String toJson(RunRecord reference, RunRecord subject, Comparison.Result result) {
        StringBuilder out = new StringBuilder();
        out.append("{\n  \"schema\": \"kestrel.conformance-result.v1\",\n");
        out.append("  \"scenario\": ").append(quote(reference.scenarioId())).append(",\n");
        out.append("  \"variant\": ").append(quote(reference.variant())).append(",\n");
        out.append("  \"fidelity\": ").append(quote(result.fidelity().label())).append(",\n");
        out.append("  \"conforms\": ").append(result.conforms()).append(",\n");
        out.append("  \"cause\": ").append(quote(result.cause().name())).append(",\n");
        out.append("  \"details\": ").append(array(result.details())).append(",\n");
        out.append("  \"reference\": ").append(run(reference)).append(",\n");
        out.append("  \"subject\": ").append(run(subject)).append("\n}\n");
        return out.toString();
    }

    /** Writes the report beside the build output and returns its path. */
    public static Path write(Path directory, RunRecord reference, RunRecord subject, Comparison.Result result) {
        try {
            Files.createDirectories(directory);
            Path file = directory.resolve(reference.scenarioId() + ".json");
            Files.writeString(file, toJson(reference, subject, result), StandardCharsets.UTF_8);
            return file;
        } catch (IOException e) {
            throw new IllegalStateException("could not write the conformance result", e);
        }
    }

    private static String run(RunRecord r) {
        RunRecord.Provenance p = r.provenance();
        StringBuilder out = new StringBuilder("{\n");
        out.append("    \"role\": ").append(quote(r.role().name())).append(",\n");
        out.append("    \"outcome\": ").append(quote(r.outcome().name())).append(",\n");
        out.append("    \"traceComplete\": ").append(r.traceComplete()).append(",\n");
        out.append("    \"faultEvidence\": ").append(quote(r.faultEvidence().name())).append(",\n");
        out.append("    \"mechanism\": ").append(quote(r.mechanism())).append(",\n");
        out.append("    \"backend\": ").append(quote(p.backend())).append(",\n");
        out.append("    \"backendVersion\": ").append(quote(p.backendVersion())).append(",\n");
        out.append("    \"kestrelVersion\": ").append(quote(p.kestrelVersion())).append(",\n");
        out.append("    \"kafkaRelease\": ").append(quote(p.kafkaRelease())).append(",\n");
        out.append("    \"effectiveProfile\": ").append(quote(p.effectiveProfile())).append(",\n");
        out.append("    \"client\": ").append(quote(p.clientLibrary() + " " + p.clientVersion())).append(",\n");
        out.append("    \"clientConfig\": ").append(map(p.clientConfig())).append(",\n");
        out.append("    \"observables\": ").append(map(r.observables())).append("\n  }");
        return out.toString();
    }

    private static String map(Map<String, String> values) {
        StringBuilder out = new StringBuilder("{");
        boolean first = true;
        for (Map.Entry<String, String> e : new TreeMap<>(values).entrySet()) {
            out.append(first ? "" : ", ").append(quote(e.getKey())).append(": ").append(quote(e.getValue()));
            first = false;
        }
        return out.append("}").toString();
    }

    private static String array(List<String> values) {
        StringBuilder out = new StringBuilder("[");
        for (int i = 0; i < values.size(); i++) {
            out.append(i == 0 ? "" : ", ").append(quote(values.get(i)));
        }
        return out.append("]").toString();
    }

    static String quote(String value) {
        StringBuilder out = new StringBuilder("\"");
        for (char c : value.toCharArray()) {
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> {
                    if (c < 0x20) {
                        out.append(String.format("\\u%04x", (int) c));
                    } else {
                        out.append(c);
                    }
                }
            }
        }
        return out.append('"').toString();
    }
}
