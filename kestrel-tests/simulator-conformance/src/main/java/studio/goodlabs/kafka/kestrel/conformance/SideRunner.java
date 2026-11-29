// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.conformance;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Supplier;

/**
 * Runs one side of a comparison so that it always yields a record. A side that throws (a topic that could not be
 * created, a client that lost its broker, a scan that failed) is an {@code INFRASTRUCTURE_ERROR} run with the error
 * kept as evidence, not an exception that takes the evidence of the whole comparison with it. {@link Comparison}
 * treats such a run as void, so a reference that could not run is {@code Inconclusive}, never a simulator divergence.
 */
public final class SideRunner {

    private SideRunner() {}

    /** The pieces of provenance that can be known without running anything. */
    public record Identity(RunRecord.Role role, String scenarioId, String variant, String mechanism,
            RunRecord.FaultEvidence faultEvidence) {}

    public static RunRecord run(
            Identity identity,
            Supplier<RunRecord.Provenance> provenance,
            Supplier<Map<String, String>> workload) {
        return run(identity, provenance, workload, () -> {});
    }

    /**
     * @param cleanup releases what the side opened. It runs whatever the workload did, and a cleanup that throws makes
     *     the side an {@code INFRASTRUCTURE_ERROR} run that is never clean: the workload's own observations (or its
     *     own error) stay in the record next to the cleanup error, so neither hides the other.
     */
    public static RunRecord run(
            Identity identity,
            Supplier<RunRecord.Provenance> provenance,
            Supplier<Map<String, String>> workload,
            Runnable cleanup) {
        RunRecord.Provenance known;
        try {
            known = provenance.get();
        } catch (RuntimeException e) {
            known = new RunRecord.Provenance("", "", "", "", "", "", "", Map.of());
            Map<String, String> evidence = error("provenance", e);
            cleanup(cleanup, evidence);
            return failed(identity, known, evidence);
        }
        Map<String, String> observed = null;
        Map<String, String> evidence = null;
        try {
            observed = workload.get();
        } catch (RuntimeException e) {
            evidence = error("workload", e);
        }
        Map<String, String> cleanupEvidence = new LinkedHashMap<>();
        cleanup(cleanup, cleanupEvidence);
        if (evidence == null && cleanupEvidence.isEmpty()) {
            return new RunRecord(identity.role(), known, identity.scenarioId(), identity.variant(), RunRecord.Outcome.PASSED, true,
                    identity.faultEvidence(), identity.mechanism(), observed);
        }
        Map<String, String> record = new LinkedHashMap<>();
        if (evidence != null) {
            record.putAll(evidence);
        } else {
            record.putAll(observed);
            record.put("error-stage", "cleanup");
        }
        cleanupEvidence.forEach(record::put);
        return failed(identity, known, record);
    }

    private static void cleanup(Runnable cleanup, Map<String, String> evidence) {
        try {
            cleanup.run();
        } catch (RuntimeException e) {
            evidence.put("cleanup-error", e.getClass().getName() + ": " + String.valueOf(e.getMessage()));
        }
    }

    private static Map<String, String> error(String stage, RuntimeException e) {
        Map<String, String> evidence = new LinkedHashMap<>();
        evidence.put("error-stage", stage);
        evidence.put("error", e.getClass().getName() + ": " + String.valueOf(e.getMessage()));
        Throwable cause = e.getCause();
        if (cause != null) {
            evidence.put("error-cause", cause.getClass().getName() + ": " + String.valueOf(cause.getMessage()));
        }
        return evidence;
    }

    private static RunRecord failed(Identity identity, RunRecord.Provenance provenance, Map<String, String> evidence) {
        return new RunRecord(identity.role(), provenance, identity.scenarioId(), identity.variant(),
                RunRecord.Outcome.INFRASTRUCTURE_ERROR, false, identity.faultEvidence(), identity.mechanism(), evidence);
    }
}
