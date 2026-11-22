package studio.goodlabs.kafka.kestrel.application.port.in;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import studio.goodlabs.kafka.kestrel.domain.outcome.EvidenceSummary;
import studio.goodlabs.kafka.kestrel.domain.outcome.StepResult;
import studio.goodlabs.kafka.kestrel.domain.outcome.StepStatus;

/**
 * What becomes of each step of one run, readable while the run is still going (D8-16, D9-06). The step engine writes it
 * as steps start and end; a caller that wants per-step results gives one to {@link ExecuteScenario#run(
 * studio.goodlabs.kafka.kestrel.domain.scenario.Scenario, StepProgress)} and reads {@link #snapshot()} whenever it likes
 * (the result of the run carries the final one). A step's status moves forward only: a terminal status never changes.
 *
 * <p>Thread safe. The recording methods belong to the engine; they are public only because the engine is in another
 * package, and they validate nothing a caller could rely on.
 */
public final class StepProgress {

    private final Map<String, StepResult> steps = new LinkedHashMap<>();
    private EvidenceSummary evidence;

    private StepProgress() {}

    public static StepProgress create() {
        return new StepProgress();
    }

    /** Every step recorded so far, in the order they were declared. A consistent copy. */
    public synchronized List<StepResult> snapshot() {
        return List.copyOf(new ArrayList<>(steps.values()));
    }

    /** A summary of the evidence the run judged (D7-18), once the backend completed its trace; empty before and for a run that never did. */
    public synchronized Optional<EvidenceSummary> evidence() {
        return Optional.ofNullable(evidence);
    }

    // ---- recording (the engine) ----

    /** Keeps the summary of the evidence of a run whose trace is complete. */
    public synchronized void recordEvidence(EvidenceSummary summary) {
        this.evidence = Objects.requireNonNull(summary, "summary");
    }

    /** Declares a step that has not started. Declaring a known path changes nothing. */
    public synchronized void declare(String path, String kind) {
        steps.putIfAbsent(Objects.requireNonNull(path, "path"), new StepResult(path, kind, StepStatus.PENDING, ""));
    }

    public synchronized void start(String path) {
        StepResult known = steps.get(path);
        if (known != null && !known.status().terminal()) {
            steps.put(path, new StepResult(path, known.kind(), StepStatus.RUNNING, ""));
        }
    }

    /** Ends a step once; a step that has already ended keeps what it recorded. */
    public synchronized void end(String path, StepStatus status, String detail) {
        if (!status.terminal()) {
            throw new IllegalArgumentException("a step ends in a terminal status, not " + status);
        }
        StepResult known = steps.get(path);
        if (known != null && !known.status().terminal()) {
            steps.put(path, new StepResult(path, known.kind(), status, detail));
        }
    }

    /** Marks every step still pending below {@code prefix} as skipped: it is on a path that was not taken. */
    public synchronized void skipBelow(String prefix) {
        for (Map.Entry<String, StepResult> entry : new ArrayList<>(steps.entrySet())) {
            StepResult step = entry.getValue();
            if (entry.getKey().startsWith(prefix + ".") && step.status() == StepStatus.PENDING) {
                steps.put(entry.getKey(), new StepResult(step.path(), step.kind(), StepStatus.SKIPPED, "this path was not taken"));
            }
        }
    }

    /** The run has ended: a step that never started was not reached, and one that was still running was cancelled. */
    public synchronized void finish() {
        for (Map.Entry<String, StepResult> entry : new ArrayList<>(steps.entrySet())) {
            StepResult step = entry.getValue();
            if (step.status() == StepStatus.PENDING) {
                steps.put(entry.getKey(), new StepResult(step.path(), step.kind(), StepStatus.NOT_REACHED, "the run ended before it started"));
            } else if (step.status() == StepStatus.RUNNING) {
                steps.put(entry.getKey(), new StepResult(step.path(), step.kind(), StepStatus.CANCELLED, "the run ended while it was running"));
            }
        }
    }
}
