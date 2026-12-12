// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.in;

import java.util.ArrayList;
import java.util.ArrayDeque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import studio.goodlabs.kafka.kestrel.application.port.Spi;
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
@Spi
public final class StepProgress {

    private final Map<String, StepResult> steps = new LinkedHashMap<>();
    private final List<Consumer<StepResult>> listeners = new CopyOnWriteArrayList<>();
    private EvidenceSummary evidence;
    private Consumer<studio.goodlabs.kafka.kestrel.domain.assertion.Evidence> evidenceListener;

    /** Optional one-shot synchronous delivery of the complete trace and captured witnesses at judgment.
     * Register before execution; the consumer owns bounded retention and must not block. A callback is
     * diagnostic, not an assertion, and a callback failure cannot change the verdict. */
    public synchronized void onJudgedEvidence(Consumer<studio.goodlabs.kafka.kestrel.domain.assertion.Evidence> listener) {
        if (finished || evidence != null || evidenceListener != null) throw new IllegalStateException("register evidence before execution, once");
        evidenceListener = Objects.requireNonNull(listener);
    }

    /** Engine-only. No delivery when the trace cannot be completed. */
    public void recordJudgedEvidence(java.util.function.Supplier<studio.goodlabs.kafka.kestrel.domain.assertion.Evidence> capture) {
        Consumer<studio.goodlabs.kafka.kestrel.domain.assertion.Evidence> listener;
        synchronized (this) {
            if (finished) return;
            listener = evidenceListener;
            evidenceListener = null;
        }
        if (listener != null) {
            try { listener.accept(capture.get()); }
            catch (RuntimeException failure) {
                System.getLogger(StepProgress.class.getName()).log(System.Logger.Level.WARNING, "Evidence capture failed", failure);
            }
        }
    }
    private boolean finished;
    private boolean publishing;
    private final List<StepResult> journal = new ArrayList<>();
    private final ArrayDeque<StepResult> pending = new ArrayDeque<>();

    private StepProgress() {}

    public static StepProgress create() {
        return new StepProgress();
    }

    /** Every step recorded so far in structural declaration order, independent of concurrent repeat expansion. */
    public synchronized List<StepResult> snapshot() {
        // Non-step path segments (branch, then/else, iteration) belong to the nearest enclosing step.
        // At each level insertion order is the engine's structural order: branches are declared as a batch,
        // and only a single actor declares iterations of any particular repeat instance.
        Map<String, List<StepResult>> children = new LinkedHashMap<>();
        for (StepResult step : steps.values()) {
            String parent = step.path();
            do {
                int dot = parent.lastIndexOf('.');
                parent = dot < 0 ? "" : parent.substring(0, dot);
            } while (!parent.isEmpty() && !steps.containsKey(parent));
            children.computeIfAbsent(parent, ignored -> new ArrayList<>()).add(step);
        }
        List<StepResult> ordered = new ArrayList<>(steps.size());
        append("", children, ordered);
        return List.copyOf(ordered);
    }

    private static void append(String parent, Map<String, List<StepResult>> children, List<StepResult> ordered) {
        for (StepResult step : children.getOrDefault(parent, List.of())) {
            ordered.add(step);
            append(step.path(), children, ordered);
        }
    }

    /** A summary of the evidence the run judged (D7-18), once the backend completed its trace; empty before and for a run that never did. */
    public synchronized Optional<EvidenceSummary> evidence() {
        return Optional.ofNullable(evidence);
    }

    /**
     * Calls {@code listener} with each step as it changes status (a step's first declaration is not a change). Called on the
     * thread draining the notifications, outside the progress lock. Concurrent and reentrant changes are queued in
     * commit order. A listener must not block indefinitely; a notification may lag the authoritative snapshot.
     */
    public void onChange(Consumer<StepResult> listener) {
        listeners.add(Objects.requireNonNull(listener, "listener"));
    }

    // ---- recording (the engine) ----

    /** Keeps the summary of the evidence of a run whose trace is complete. */
    public synchronized void recordEvidence(EvidenceSummary summary) {
        if (!finished) this.evidence = Objects.requireNonNull(summary, "summary");
    }

    /** Declares a step that has not started. Declaring a known path changes nothing. */
    public synchronized void declare(String path, String kind) {
        if (finished) return;
        steps.putIfAbsent(Objects.requireNonNull(path, "path"), new StepResult(path, kind, StepStatus.PENDING, ""));
    }

    public void start(String path) {
        synchronized (this) { change(path, StepStatus.RUNNING, ""); }
        publish();
    }

    /** Ends a step once; a step that has already ended keeps what it recorded. */
    public void end(String path, StepStatus status, String detail) {
        if (!status.terminal()) {
            throw new IllegalArgumentException("a step ends in a terminal status, not " + status);
        }
        synchronized (this) { change(path, status, detail); }
        publish();
    }

    /** Marks every step still pending below {@code prefix} as skipped: it is on a path that was not taken. */
    public void skipBelow(String prefix) {
        synchronized (this) {
            for (String path : new ArrayList<>(steps.keySet())) {
                if (path.startsWith(prefix + ".") && steps.get(path).status() == StepStatus.PENDING) {
                    change(path, StepStatus.SKIPPED, "this path was not taken");
                }
            }
        }
        publish();
    }

    /** The run has ended: a step that never started was not reached, and one that was still running was cancelled. */
    public void finish() {
        synchronized (this) {
            for (String path : new ArrayList<>(steps.keySet())) {
                StepStatus now = steps.get(path).status();
                if (now == StepStatus.PENDING) {
                    change(path, StepStatus.NOT_REACHED, "the run ended before it started");
                } else if (now == StepStatus.RUNNING) {
                    change(path, StepStatus.CANCELLED, "the run ended while it was running");
                }
            }
            finished = true;
            evidenceListener = null;
        }
        publish();
    }

    /** Authoritative committed transitions after a zero-based offset, for ordered host publication. */
    public synchronized List<StepResult> changesSince(int offset) {
        return List.copyOf(journal.subList(offset, journal.size()));
    }

    private void change(String path, StepStatus status, String detail) {
        StepResult known = steps.get(path);
        if (finished || known == null || known.status().terminal() || known.status() == status) {
            return;
        }
        StepResult next = new StepResult(path, known.kind(), status, detail);
        steps.put(path, next);
        journal.add(next);
        pending.addLast(next);
    }

    private void publish() {
        synchronized (this) {
            if (publishing) return;
            publishing = true;
        }
        while (true) {
            StepResult step;
            synchronized (this) {
                step = pending.pollFirst();
                if (step == null) {
                    publishing = false;
                    return;
                }
            }
            for (Consumer<StepResult> listener : listeners) {
                try {
                    listener.accept(step);
                } catch (RuntimeException failure) {
                    System.getLogger(StepProgress.class.getName()).log(System.Logger.Level.WARNING,
                            "Step progress listener failed", failure);
                } catch (Error failure) {
                    synchronized (this) { publishing = false; }
                    throw failure;
                }
            }
        }
    }
}
