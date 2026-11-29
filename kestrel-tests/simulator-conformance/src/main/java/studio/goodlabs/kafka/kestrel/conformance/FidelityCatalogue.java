// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.conformance;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Validates {@code docs/conformance/fidelity-catalogue.tsv}: the version-controlled semantic claims about how a backend
 * relates to real Kafka. A claim is only as strong as the evidence behind it, so a classification other than
 * {@code Unverified} must point at a retained result that says the same, and a claim that names a capability the
 * backend does not advertise or a duplicate scenario is refused. It needs no Docker.
 */
public final class FidelityCatalogue {

    private FidelityCatalogue() {}

    public static final List<String> HEADER = List.of(
            "scenario_id", "contract", "scenario_type", "backends", "capabilities", "kafka_targets", "clients", "mechanism",
            "witnesses", "invariants", "fidelity", "evidence", "limitations", "variant", "client_config", "expected");

    private static final Set<String> TYPES = Set.of("baseline", "fault", "robustness");
    private static final Set<String> MECHANISMS = Set.of(
            "none", "client-side", "wire-loss", "synthetic-broker-response", "broker-state", "topology", "transport");
    /** The backend that is the real-Kafka reference: the only one that may be the reference side of a comparison. */
    public static final String REFERENCE_BACKEND = "apache-kafka";

    private static final Pattern ID = Pattern.compile("[a-z]+(\\.[a-z0-9-]+)+");

    /**
     * @param advertisedSource the text of the file that lists what the backend advertises
     * @param retainedResult the text of the retained result a path names, or null if there is no such file
     */
    public static List<String> problems(
            List<String> lines,
            String advertisedSource,
            java.util.function.Function<String, String> retainedResult) {
        List<String> problems = new ArrayList<>();
        if (lines.isEmpty() || !HEADER.equals(List.of(lines.get(0).split("\t", -1)))) {
            return List.of("the header is not the expected one");
        }
        Set<String> seen = new HashSet<>();
        for (String line : lines.subList(1, lines.size())) {
            String[] c = line.split("\t", -1);
            if (c.length != HEADER.size()) {
                problems.add("a row with " + c.length + " columns: " + line);
                continue;
            }
            String id = c[0];
            if (!ID.matcher(id).matches()) {
                problems.add(id + ": not a stable scenario identifier");
            }
            // A scenario keeps one identity across variants; a row is one scenario in one variant.
            if (!seen.add(id + "#" + c[13])) {
                problems.add(id + ": listed twice for variant " + c[13]);
            }
            for (int i = 1; i < c.length; i++) {
                if (c[i].isBlank()) {
                    problems.add(id + ": " + HEADER.get(i) + " is empty (write - for none)");
                }
            }
            if (!TYPES.contains(c[2])) {
                problems.add(id + ": scenario_type " + c[2] + " is not one of " + TYPES);
            }
            if (!MECHANISMS.contains(c[7])) {
                problems.add(id + ": mechanism " + c[7] + " is not one of " + MECHANISMS);
            }
            if (!c[4].equals("-")) {
                for (String capability : c[4].split(" ")) {
                    if (!advertisedSource.contains("\"" + capability + "\"")) {
                        problems.add(id + ": " + capability + " is not a capability of the kfake backend");
                    }
                }
            }
            FidelityClass fidelity;
            try {
                fidelity = FidelityClass.ofLabel(c[10]);
            } catch (IllegalArgumentException e) {
                problems.add(id + ": " + e.getMessage());
                continue;
            }
            if (fidelity == FidelityClass.UNVERIFIED) {
                if (!c[11].equals("-")) {
                    problems.add(id + ": Unverified, so no evidence is expected, yet " + c[11] + " is named");
                }
            } else {
                if (c[8].equals("-")) {
                    problems.add(id + ": a claim without its independent witnesses");
                }
                String document = c[11].equals("-") ? null : retainedResult.apply(c[11]);
                if (document == null) {
                    problems.add(id + ": " + fidelity.label() + " claimed with no retained result (" + c[11] + ")");
                } else {
                    problems.addAll(checkRetained(id, c, fidelity, document));
                }
            }
        }
        return problems;
    }

    /**
     * A claim is checked against everything the retained result says it is about: the scenario, the classification, the
     * backends, the Kafka release, the client, the outcomes and the mechanism. A result that is genuine but belongs to
     * another scenario, another release or another client is not evidence for this one.
     */
    /** {@code k=v;k=v} as a map; {@code -} is no configuration. */
    static Map<String, String> clientConfig(String text) {
        Map<String, String> out = new java.util.TreeMap<>();
        if (!text.equals("-")) {
            for (String pair : text.split(";")) {
                int eq = pair.indexOf('=');
                out.put(eq < 0 ? pair : pair.substring(0, eq), eq < 0 ? "" : pair.substring(eq + 1));
            }
        }
        return out;
    }

    /**
     * The retained verdict is recomputed with {@link Comparison} from the two recorded runs and the catalogue's own
     * invariants and expectations, never from the retained text of the contract: a result whose observations contradict
     * its claim, or whose stored cause or classification does not follow from them, is refused.
     */
    private static List<String> recompute(String where, String id, String[] c, FidelityClass fidelity, RetainedResult result) {
        Map<String, String> expected = new java.util.TreeMap<>();
        for (String pair : c[15].equals("-") ? new String[0] : c[15].split(" ")) {
            int eq = pair.indexOf('=');
            if (eq <= 0) {
                return List.of(id + ": expected has the malformed entry " + pair + " (write k=v, separated by spaces)");
            }
            expected.put(pair.substring(0, eq), pair.substring(eq + 1));
        }
        Comparison.Result recomputed;
        try {
            recomputed = Comparison.compare(
                    result.reference().toRunRecord(result.scenario(), result.variant()),
                    result.subject().toRunRecord(result.scenario(), result.variant()),
                    new Comparison.Contract(new java.util.TreeSet<>(List.of(c[9].split(" "))), expected));
        } catch (IllegalArgumentException e) {
            return List.of(where + " cannot be re-evaluated: " + e.getMessage());
        }
        List<String> problems = new ArrayList<>();
        if (recomputed.fidelity() != fidelity) {
            problems.add(where + " is " + fidelity.label() + " but its recorded runs re-evaluate to " + recomputed.fidelity().label()
                    + " (" + recomputed.cause() + ": " + recomputed.details() + ")");
        }
        if (!result.cause().equals(recomputed.cause().name())) {
            problems.add(where + " records cause " + result.cause() + " but its runs re-evaluate to " + recomputed.cause());
        }
        return problems;
    }

    static List<String> checkRetained(String id, String[] c, FidelityClass fidelity, String document) {
        List<String> problems = new ArrayList<>();
        RetainedResult result;
        try {
            result = RetainedResult.parse(document);
        } catch (IllegalArgumentException e) {
            return List.of(id + ": the retained result is not readable: " + e.getMessage());
        }
        String where = id + ": the retained result " + c[11];
        if (!result.schema().equals("kestrel.conformance-result.v1")) {
            problems.add(where + " has schema " + result.schema());
        }
        if (!result.scenario().equals(id)) {
            problems.add(where + " belongs to scenario " + result.scenario());
        }
        if (!result.fidelity().equals(fidelity.label())) {
            problems.add(id + ": the catalogue says " + fidelity.label() + " but the retained result says " + result.fidelity());
        }
        boolean conforming = fidelity == FidelityClass.REPRODUCED || fidelity == FidelityClass.SEMANTICALLY_EQUIVALENT;
        if (result.conforms() != conforming) {
            problems.add(where + " says conforms=" + result.conforms() + ", which does not fit " + fidelity.label());
        }
        List<String> backends = List.of(c[3].split(" "));
        RetainedResult.Side reference = result.reference();
        RetainedResult.Side subject = result.subject();
        if (!reference.role().equals("REFERENCE")) {
            problems.add(where + " has a reference side whose role is " + reference.role());
        }
        if (!subject.role().equals("SUBJECT")) {
            problems.add(where + " has a subject side whose role is " + subject.role());
        }
        if (!reference.backend().equals(REFERENCE_BACKEND)) {
            problems.add(where + " has " + reference.backend() + " as its reference, which is not the real-Kafka reference " + REFERENCE_BACKEND);
        }
        if (subject.backend().equals(REFERENCE_BACKEND)) {
            problems.add(where + " has the real-Kafka reference as its subject, so nothing was compared with it");
        }
        if (!result.variant().equals(c[13])) {
            problems.add(where + " is for variant " + result.variant() + ", not the claimed " + c[13]);
        }
        Map<String, String> claimedConfig = clientConfig(c[14]);
        for (RetainedResult.Side side : List.of(reference, subject)) {
            if (!backends.contains(side.backend())) {
                problems.add(where + " ran on " + side.backend() + ", which the claim does not list");
            }
            if (!side.kafkaRelease().startsWith(c[5])) {
                problems.add(where + " is for Kafka " + side.kafkaRelease() + ", not the claimed " + c[5]);
            }
            String[] client = side.client().split(" ", 2);
            if (client.length != 2 || !c[6].contains(client[0]) || !c[6].contains(client[1])) {
                problems.add(where + " used " + side.client() + ", which the claim does not state");
            }
            if (!side.clientConfig().equals(claimedConfig)) {
                problems.add(where + " " + side.role() + " ran with client configuration " + side.clientConfig()
                        + ", not the claimed " + claimedConfig);
            }
            if (conforming && (!side.outcome().equals("PASSED") || !side.traceComplete())) {
                problems.add(where + " has a " + side.role() + " that did not pass with a complete trace");
            }
            if (side.backendVersion().isBlank() || side.kestrelVersion().isBlank() || side.effectiveProfile().isBlank()) {
                problems.add(where + " lacks version provenance for the " + side.role());
            }
        }
        if (conforming && !result.subject().mechanism().equals(c[7])) {
            problems.add(where + " used mechanism " + result.subject().mechanism() + ", not the claimed " + c[7]);
        }
        for (String invariant : c[9].split(" ")) {
            if (!result.reference().observables().containsKey(invariant)
                    || !result.subject().observables().containsKey(invariant)) {
                problems.add(where + " does not record the invariant " + invariant);
            }
        }
        problems.addAll(recompute(where, id, c, fidelity, result));
        return problems;
    }
}
