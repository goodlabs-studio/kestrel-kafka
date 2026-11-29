// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.in;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import studio.goodlabs.kafka.kestrel.domain.outcome.EvidenceSummary;
import studio.goodlabs.kafka.kestrel.domain.outcome.StepResult;
import studio.goodlabs.kafka.kestrel.domain.outcome.StepStatus;

/**
 * What becomes of each step of one run, readable while the run is still going (D8-16, D9-06). The step engine writes it
 * as steps start and end; a caller that wants per-step results gives one to {@link ExecuteScenario#run(
 * studio.goodlabs.kafka.kestrel.domain.scenario.Scenario, StepProgress)} and reads {@link #snapshot()} whenever it likes
 * (the result of the run carries the final one). A step's status moves forward only: a terminal status never changes.
 * It also keeps the summary of the evidence the run judged ({@link #evidence()}), and tells a listener of each change
 * ({@link #onChange}), outside its own lock and in the order the changes were made.
 *
 * <p>Thread safe. The recording methods belong to the engine; they are public only because the engine is in another
 * package, and they validate nothing a caller could rely on.
 */
public final class StepProgress {

    private final Map<String, StepResult> steps = new LinkedHashMap<>();
    private final List<Consumer<StepResult>> listeners = new CopyOnWriteArrayList<>();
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

    /**
     * Calls {@code listener} with each step as it changes status (a step's first declaration is not a change). Called on the
     * thread that made the change, after the progress has released its own lock, so a listener may take other locks.
     */
    public void onChange(Consumer<StepResult> listener) {
        listeners.add(Objects.requireNonNull(listener, "listener"));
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

    public void start(String path) {
        fire(change(path, StepStatus.RUNNING, ""));
    }

    /** Ends a step once; a step that has already ended keeps what it recorded. */
    public void end(String path, StepStatus status, String detail) {
        if (!status.terminal()) {
            throw new IllegalArgumentException("a step ends in a terminal status, not " + status);
        }
        fire(change(path, status, detail));
    }

    /** Marks every step still pending below {@code prefix} as skipped: it is on a path that was not taken. */
    public void skipBelow(String prefix) {
        List<StepResult> changed = new ArrayList<>();
        synchronized (this) {
            for (String path : new ArrayList<>(steps.keySet())) {
                if (path.startsWith(prefix + ".") && steps.get(path).status() == StepStatus.PENDING) {
                    changed.addAll(change(path, StepStatus.SKIPPED, "this path was not taken"));
                }
            }
        }
        fire(changed);
    }

    /** The run has ended: a step that never started was not reached, and one that was still running was cancelled. */
    public void finish() {
        List<StepResult> changed = new ArrayList<>();
        synchronized (this) {
            for (String path : new ArrayList<>(steps.keySet())) {
                StepStatus now = steps.get(path).status();
                if (now == StepStatus.PENDING) {
                    changed.addAll(change(path, StepStatus.NOT_REACHED, "the run ended before it started"));
                } else if (now == StepStatus.RUNNING) {
                    changed.addAll(change(path, StepStatus.CANCELLED, "the run ended while it was running"));
                }
            }
        }
        fire(changed);
    }

    private synchronized List<StepResult> change(String path, StepStatus status, String detail) {
        StepResult known = steps.get(path);
        if (known == null || known.status().terminal() || known.status() == status) {
            return List.of();
        }
        StepResult next = new StepResult(path, known.kind(), status, detail);
        steps.put(path, next);
        return List.of(next);
    }

    private void fire(List<StepResult> changed) {
        for (StepResult step : changed) {
            for (Consumer<StepResult> listener : listeners) {
                listener.accept(step);
            }
        }
    }
}
