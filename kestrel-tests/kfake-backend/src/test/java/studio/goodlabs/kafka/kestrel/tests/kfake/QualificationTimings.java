// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentLinkedQueue;

/**
 * Per-plan, per-phase wall-clock timings of an exhaustive qualification, written whether the plans pass or fail so that a
 * successful CI run keeps the same evidence as a failed one. Measurement only: nothing here decides an outcome, and the
 * timings are never asserted on (they depend on the machine, as {@code gradle/perf-budget.properties} says).
 *
 * <p>One recorder per test class. {@link #flush()} writes {@code <dir>/<class>.tsv} when {@code kestrel.timings.dir} names a
 * directory (the Gradle {@code test} task sets it to a build directory); otherwise it writes nothing.
 */
final class QualificationTimings {
    /** The phase names a row may carry, so the reports of the Java and the remote path compare. */
    static final String STARTUP = "startup", VALIDATE = "validate", EXECUTE = "execute", JUDGE = "judge", CLEANUP = "cleanup";

    private record Row(String plan, String phase, long millis, boolean ok) {}

    private final String scope;
    private final ConcurrentLinkedQueue<Row> rows = new ConcurrentLinkedQueue<>();

    QualificationTimings(String scope) {
        this.scope = scope;
    }

    /** Runs {@code body}, recording how long it took under {@code phase} for {@code plan}, even when it throws. */
    <T> T phase(String plan, String phase, Callable<T> body) throws Exception {
        long start = System.nanoTime();
        boolean ok = false;
        try {
            T result = body.call();
            ok = true;
            return result;
        } finally {
            rows.add(new Row(plan, phase, (System.nanoTime() - start) / 1_000_000, ok));
        }
    }

    void phase(String plan, String phase, ThrowingRunnable body) throws Exception {
        phase(plan, phase, () -> {
            body.run();
            return null;
        });
    }

    interface ThrowingRunnable {
        void run() throws Exception;
    }

    /** Writes the report, if a directory was configured. A report that cannot be written never fails the qualification. */
    void flush() {
        String dir = System.getProperty("kestrel.timings.dir");
        if (dir == null || dir.isBlank()) {
            return;
        }
        List<String> lines = new ArrayList<>();
        lines.add("plan\tphase\tmillis\tok");
        rows.stream().sorted((a, b) -> a.plan().compareTo(b.plan())).forEach(r -> lines.add(r.plan() + "\t" + r.phase() + "\t" + r.millis() + "\t" + r.ok()));
        try {
            Path target = Path.of(dir);
            Files.createDirectories(target);
            Files.write(target.resolve(scope + ".tsv"), lines, StandardCharsets.UTF_8);
        } catch (IOException e) {
            System.err.println("qualification timings for " + scope + " were not written: " + e);
        }
    }

    /**
     * How many plans one qualification runs at once ({@code -Pkestrel.qualification.parallelism}, default 2, which is what the
     * two-vCPU CI runner can hold; 1 is the serial diagnostic mode). Isolation does not depend on it: every plan has its own
     * backend session and clients.
     */
    static int parallelism() {
        String value = System.getProperty("kestrel.qualification.parallelism", "2");
        try {
            return Math.max(1, Integer.parseInt(value.trim()));
        } catch (NumberFormatException e) {
            throw new IllegalStateException("kestrel.qualification.parallelism must be a whole number, not '" + value + "'", e);
        }
    }
}
