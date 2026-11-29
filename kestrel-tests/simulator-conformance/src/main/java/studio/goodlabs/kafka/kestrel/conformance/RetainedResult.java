// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.conformance;

import java.util.Map;
import java.util.TreeMap;

/**
 * A retained {@code kestrel.conformance-result.v1} document, read back whole as a structure so that a catalogue claim can
 * be checked against what the result is about: the roles and backends of its two sides, the scenario variant, the exact
 * client configuration, the outcomes and the provenance, not only the verdict. {@link ConformanceReport} writes the format.
 */
public record RetainedResult(
        String schema,
        String scenario,
        String variant,
        String fidelity,
        boolean conforms,
        String cause,
        Side reference,
        Side subject) {

    /** One side of the comparison as it was recorded. */
    public record Side(
            String role,
            String outcome,
            boolean traceComplete,
            String faultEvidence,
            String mechanism,
            String backend,
            String backendVersion,
            String kestrelVersion,
            String kafkaRelease,
            String effectiveProfile,
            String client,
            Map<String, String> clientConfig,
            Map<String, String> observables) {

        /** The run as {@link Comparison} reads it, so a retained verdict can be recomputed rather than trusted. */
        RunRecord toRunRecord(String scenario, String variant) {
            String[] library = client.split(" ", 2);
            return new RunRecord(
                    RunRecord.Role.valueOf(role),
                    new RunRecord.Provenance(kestrelVersion, backend, backendVersion, kafkaRelease, effectiveProfile,
                            library[0], library.length > 1 ? library[1] : "", clientConfig),
                    scenario, variant, RunRecord.Outcome.valueOf(outcome), traceComplete,
                    RunRecord.FaultEvidence.valueOf(faultEvidence), mechanism, observables);
        }
    }

    /** @throws IllegalArgumentException when the text is not a result of the expected shape */
    public static RetainedResult parse(String json) {
        Map<String, Object> root = Json.object(Json.parse(json), "the document");
        return new RetainedResult(
                text(root, "schema"), text(root, "scenario"), text(root, "variant"), text(root, "fidelity"),
                bool(root, "conforms"), text(root, "cause"),
                side(Json.object(root.get("reference"), "reference")), side(Json.object(root.get("subject"), "subject")));
    }

    private static Side side(Map<String, Object> o) {
        return new Side(text(o, "role"), text(o, "outcome"), bool(o, "traceComplete"), text(o, "faultEvidence"),
                text(o, "mechanism"), text(o, "backend"), text(o, "backendVersion"), text(o, "kestrelVersion"),
                text(o, "kafkaRelease"), text(o, "effectiveProfile"), text(o, "client"),
                strings(o, "clientConfig"), strings(o, "observables"));
    }

    private static String text(Map<String, Object> o, String key) {
        if (!(o.get(key) instanceof String)) {
            throw new IllegalArgumentException("not a conformance result: " + key + " is missing or not a string");
        }
        return (String) o.get(key);
    }

    private static boolean bool(Map<String, Object> o, String key) {
        if (!(o.get(key) instanceof Boolean)) {
            throw new IllegalArgumentException("not a conformance result: " + key + " is missing or not a boolean");
        }
        return (Boolean) o.get(key);
    }

    private static Map<String, String> strings(Map<String, Object> o, String key) {
        Map<String, Object> raw = Json.object(o.get(key), key);
        Map<String, String> out = new TreeMap<>();
        raw.forEach((k, v) -> {
            if (!(v instanceof String)) {
                throw new IllegalArgumentException("not a conformance result: " + key + "." + k + " is not a string");
            }
            out.put(k, (String) v);
        });
        return out;
    }
}
