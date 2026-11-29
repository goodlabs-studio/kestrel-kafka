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
 * created, a client that lost its broker, a scan that failed, an assertion of the workload) is an
 * {@code INFRASTRUCTURE_ERROR} run with the error kept as evidence, not an exception that takes the evidence of the whole
 * comparison with it. {@link Comparison} treats such a run as void, so a reference that could not run is
 * {@code Inconclusive}, never a simulator divergence.
 *
 * <p><b>What is never turned into evidence.</b> Only a {@link RuntimeException} or an {@link AssertionError} is. An error the
 * process cannot go on after ({@code OutOfMemoryError}, {@code StackOverflowError}, {@code LinkageError}, any other
 * {@link Error}) propagates unchanged: what the side opened is released first, and a failure of that release is attached to
 * it as suppressed, but no record is written for a run whose JVM cannot be trusted.
 */
public final class SideRunner {

    private SideRunner() {}

    /** The pieces of provenance that can be known without running anything. */
    public record Identity(RunRecord.Role role, String scenarioId, String variant, String mechanism,
            RunRecord.FaultEvidence faultEvidence) {}

    /**
     * What a workload established while it ran: its observations, whether the fault it induced is shown to have happened,
     * and whether its trace of events is complete. None of the last two is known before the workload has run, so none is
     * declared in the {@link Identity}.
     */
    public record Executed(Map<String, String> observables, RunRecord.FaultEvidence faultEvidence, boolean traceComplete) {
        public Executed {
            observables = Map.copyOf(observables);
        }
    }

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
        return runObserved(identity, provenance,
                () -> new Executed(workload.get(), identity.faultEvidence(), true), cleanup);
    }

    /**
     * As {@link #run(Identity, Supplier, Supplier, Runnable)}, for a workload that reports, after it ran, what fault evidence
     * it established and whether its trace is complete: the record says what happened, not what was meant to.
     */
    public static RunRecord runObserved(
            Identity identity,
            Supplier<RunRecord.Provenance> provenance,
            Supplier<Executed> workload,
            Runnable cleanup) {
        RunRecord.Provenance known = null;
        Map<String, String> evidence = null;
        Throwable fatal = null;
        try {
            known = provenance.get();
        } catch (RuntimeException | AssertionError e) {
            known = new RunRecord.Provenance("", "", "", "", "", "", "", Map.of());
            evidence = error("provenance", e);
        } catch (Throwable e) {
            fatal = e;
        }
        Executed executed = null;
        if (fatal == null && evidence == null) {
            try {
                executed = workload.get();
            } catch (RuntimeException | AssertionError e) {
                evidence = error("workload", e);
            } catch (Throwable e) {
                fatal = e;
            }
        }
        Map<String, String> cleanupEvidence = new LinkedHashMap<>();
        try {
            cleanup(cleanup, cleanupEvidence);
        } catch (Throwable cleanupFatal) {
            if (fatal == null) {
                fatal = cleanupFatal;
            } else {
                fatal.addSuppressed(cleanupFatal);
            }
        }
        if (fatal != null) {
            propagate(fatal);
        }
        if (evidence == null && cleanupEvidence.isEmpty()) {
            return new RunRecord(identity.role(), known, identity.scenarioId(), identity.variant(), RunRecord.Outcome.PASSED,
                    executed.traceComplete(), executed.faultEvidence(), identity.mechanism(), executed.observables());
        }
        Map<String, String> record = new LinkedHashMap<>();
        if (evidence != null) {
            record.putAll(evidence);
        } else {
            record.putAll(executed.observables());
            record.put("error-stage", "cleanup");
        }
        cleanupEvidence.forEach(record::put);
        return failed(identity, known, record);
    }

    /** A cleanup that fails with a recoverable error is evidence; any other error is the caller's to propagate. */
    private static void cleanup(Runnable cleanup, Map<String, String> evidence) {
        try {
            cleanup.run();
        } catch (RuntimeException | AssertionError e) {
            evidence.put("cleanup-error", e.getClass().getName() + ": " + String.valueOf(e.getMessage()));
        }
    }

    private static void propagate(Throwable fatal) {
        if (fatal instanceof Error error) {
            throw error;
        }
        // Not reachable for a Supplier or Runnable, which cannot throw a checked exception except by sneaking it.
        throw new IllegalStateException("a checked exception escaped a side of the comparison", fatal);
    }

    private static Map<String, String> error(String stage, Throwable e) {
        if (e.getCause() instanceof InterruptedException) {
            Thread.currentThread().interrupt();
        }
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
