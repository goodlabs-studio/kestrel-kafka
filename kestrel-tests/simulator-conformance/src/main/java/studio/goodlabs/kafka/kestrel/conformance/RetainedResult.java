package studio.goodlabs.kafka.kestrel.conformance;

import java.util.HashMap;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * A retained {@code kestrel.conformance-result.v1} document, read back whole so that a catalogue claim can be checked
 * against what the result is about, not only against its verdict. {@link ConformanceReport} writes the format, with one
 * field per line, and this reads exactly that; a document that does not have the expected shape is not a result.
 */
public record RetainedResult(
        String schema,
        String scenario,
        String variant,
        String fidelity,
        boolean conforms,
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
            Map<String, String> observables) {}

    public static RetainedResult parse(String json) {
        int refAt = json.indexOf("\"reference\": {");
        int subAt = json.indexOf("\"subject\": {");
        if (refAt < 0 || subAt < 0 || subAt < refAt) {
            throw new IllegalArgumentException("not a conformance result: no reference and subject");
        }
        String head = json.substring(0, refAt);
        return new RetainedResult(
                text(head, "schema"), text(head, "scenario"), text(head, "variant"), text(head, "fidelity"),
                Boolean.parseBoolean(raw(head, "conforms")),
                side(json.substring(refAt, subAt)), side(json.substring(subAt)));
    }

    private static Side side(String block) {
        return new Side(text(block, "role"), text(block, "outcome"), Boolean.parseBoolean(raw(block, "traceComplete")),
                text(block, "faultEvidence"), text(block, "mechanism"), text(block, "backend"), text(block, "backendVersion"),
                text(block, "kestrelVersion"), text(block, "kafkaRelease"), text(block, "effectiveProfile"), text(block, "client"),
                observables(block));
    }

    private static String text(String block, String key) {
        Matcher m = Pattern.compile("\"" + key + "\": \"((?:[^\"\\\\]|\\\\.)*)\"").matcher(block);
        if (!m.find()) {
            throw new IllegalArgumentException("not a conformance result: no " + key);
        }
        return m.group(1);
    }

    private static String raw(String block, String key) {
        Matcher m = Pattern.compile("\"" + key + "\": (true|false)").matcher(block);
        if (!m.find()) {
            throw new IllegalArgumentException("not a conformance result: no " + key);
        }
        return m.group(1);
    }

    private static Map<String, String> observables(String block) {
        Matcher outer = Pattern.compile("\"observables\": \\{([^\\n]*)\\}").matcher(block);
        Map<String, String> out = new HashMap<>();
        if (outer.find()) {
            Matcher pair = Pattern.compile("\"([^\"]+)\": \"((?:[^\"\\\\]|\\\\.)*)\"").matcher(outer.group(1));
            while (pair.find()) {
                out.put(pair.group(1), pair.group(2));
            }
        }
        return out;
    }
}
