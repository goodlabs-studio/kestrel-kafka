// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.grpc.internal.launcher;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * A child process with the lifecycle ADR-0014 (D) asks of the sidecar, independent of what the
 * child is:
 *
 * <ul>
 *   <li>Its output (standard output and error together) is <b>drained for as long as it runs</b>
 *       into a bounded buffer kept for diagnostics. A pipe nobody reads fills and blocks the child,
 *       which would stop it from ever noticing that its owner is gone or from shutting down.
 *   <li>It is <b>ready</b> when it prints a line with the given prefix; one that exits first, or does
 *       not within the startup bound, is killed and reported with what it printed, so a failed
 *       launch leaves nothing running.
 *   <li>The write end of its standard input is held open until {@link #close()}, and never written
 *       to. Closing it is the polite request to stop; when the owner dies without closing it, the
 *       operating system does it, which is the child's signal that nobody owns it any more.
 *   <li>{@link #close()} is <b>bounded</b>: it closes standard input and waits {@code graceful}, then
 *       asks the process to terminate and waits {@code terminate}, then kills it and waits
 *       {@code kill}. That it had to go past the first step is recorded and logged.
 * </ul>
 */
final class ManagedProcess implements AutoCloseable {

    /** How long each step of stopping waits before the next, harder one. */
    record Bounds(Duration graceful, Duration terminate, Duration kill) {
        Bounds {
            Objects.requireNonNull(graceful, "graceful");
            Objects.requireNonNull(terminate, "terminate");
            Objects.requireNonNull(kill, "kill");
            for (Duration bound : List.of(graceful, terminate, kill)) {
                if (bound.isNegative() || bound.isZero()) throw new IllegalArgumentException("shutdown bounds must be positive");
                bound.toNanos(); // validate before a child is launched
            }
        }

        static Bounds defaults() {
            return new Bounds(Duration.ofSeconds(5), Duration.ofSeconds(5), Duration.ofSeconds(5));
        }
    }

    private static final System.Logger LOG = System.getLogger(ManagedProcess.class.getName());
    private static final int MAX_LINES = 200;
    private static final int MAX_LINE_LENGTH = 1000;

    private final Process process;
    private final Bounds bounds;
    private final Deque<String> tail = new ArrayDeque<>();
    private final CompletableFuture<String> ready = new CompletableFuture<>();
    private final Thread drain;
    private volatile boolean terminatedForcibly;

    private ManagedProcess(Process process, String readyPrefix, Bounds bounds) {
        this.process = process;
        this.bounds = bounds;
        this.drain = new Thread(() -> drain(readyPrefix), "kestrel-sidecar-output-" + process.pid());
        this.drain.setDaemon(true);
    }

    /**
     * Starts {@code command} and waits until it prints a line starting with {@code readyPrefix}.
     *
     * @throws IOException if it cannot be started, exits first, or is not ready within
     *     {@code startupTimeout}; it is then stopped, and the message carries its output
     */
    static ManagedProcess start(List<String> command, String readyPrefix, Duration startupTimeout, Bounds bounds)
            throws IOException {
        Objects.requireNonNull(bounds, "bounds");
        Objects.requireNonNull(readyPrefix, "readyPrefix");
        if (startupTimeout.isNegative() || startupTimeout.isZero()) throw new IllegalArgumentException("startup timeout must be positive");
        long startupNanos = startupTimeout.toNanos();
        Process started = new ProcessBuilder(command).redirectErrorStream(true).start();
        ManagedProcess managed = new ManagedProcess(started, readyPrefix, bounds);
        managed.drain.start();
        try {
            managed.ready.get(startupNanos, TimeUnit.NANOSECONDS);
        } catch (TimeoutException e) {
            throw managed.failedStart("did not report that it was ready within " + startupTimeout, e);
        } catch (ExecutionException e) {
            throw managed.failedStart("exited before it was ready", e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw managed.failedStart("was interrupted while waiting for it to be ready", e);
        }
        return managed;
    }

    private IOException failedStart(String what, Throwable cause) {
        String output = diagnostics();
        IOException failure = new IOException(
                "the process " + process.pid() + " " + what + (output.isEmpty() ? "" : "; its output:\n" + output), cause);
        try {
            close();
        } catch (IOException e) {
            failure.addSuppressed(e);
        }
        return failure;
    }

    /**
     * Reads the output as a stream, never a line at a time: a child that prints an enormous line
     * with no newline must cost no more memory than a short one, so at most {@code MAX_LINE_LENGTH}
     * characters of any line are held and the rest is consumed and dropped as it arrives.
     */
    private void drain(String readyPrefix) {
        try (Reader in = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
            StringBuilder line = new StringBuilder();
            boolean cut = false;
            char[] buffer = new char[8192];
            for (int n = in.read(buffer); n >= 0; n = in.read(buffer)) {
                for (int i = 0; i < n; i++) {
                    char c = buffer[i];
                    if (c == '\n') {
                        finishLine(line, cut, readyPrefix);
                        line.setLength(0);
                        cut = false;
                    } else if (c != '\r') {
                        if (line.length() < MAX_LINE_LENGTH) {
                            line.append(c);
                        } else {
                            cut = true;
                        }
                    }
                }
            }
            if (line.length() > 0) {
                finishLine(line, cut, readyPrefix);
            }
        } catch (IOException e) {
            ready.completeExceptionally(e);
        } finally {
            ready.completeExceptionally(new IOException("the process closed its output"));
        }
    }

    private void finishLine(StringBuilder line, boolean cut, String readyPrefix) {
        String kept = cut ? line + "..." : line.toString();
        synchronized (tail) {
            if (tail.size() == MAX_LINES) {
                tail.removeFirst();
            }
            tail.addLast(kept);
        }
        if (!ready.isDone() && kept.startsWith(readyPrefix)) {
            ready.complete(kept.substring(readyPrefix.length()).trim());
        }
    }

    /** What followed the ready prefix on the line that said the process was ready. */
    String readyValue() {
        return ready.join();
    }

    long pid() {
        return process.pid();
    }

    boolean isAlive() {
        return process.isAlive();
    }

    /** Whether stopping it had to go past asking it to leave: it did not exit on its own. */
    boolean terminatedForcibly() {
        return terminatedForcibly;
    }

    /** The last lines it printed, bounded in number and in length. */
    String diagnostics() {
        synchronized (tail) {
            return String.join("\n", tail);
        }
    }

    /**
     * Stops the process within the bounds and reports it if it had to be forced. Idempotent once it
     * has succeeded; a process that survives being killed is an error and may be tried again.
     */
    @Override
    public synchronized void close() throws IOException {
        // Cleanup owns the process even if the caller was cancelled. Interruption is restored
        // after the bounded attempt, not used as evidence of death.
        boolean[] interrupted = {Thread.interrupted()};
        try {
            closeInput();
            if (process.isAlive() && !waitFor(bounds.graceful(), interrupted)) {
                terminatedForcibly = true;
                LOG.log(System.Logger.Level.WARNING,
                        "the sidecar process {0} did not exit within {1} of its owner letting go; its output:\n{2}",
                        process.pid(), bounds.graceful(), diagnostics());
                process.destroy();
                if (!waitFor(bounds.terminate(), interrupted)) {
                    process.destroyForcibly();
                    if (!waitFor(bounds.kill(), interrupted)) {
                        throw new IOException("the process " + process.pid() + " is still running after it was killed");
                    }
                }
            }
            long started = System.nanoTime();
            while (drain.isAlive()) {
                long left = bounds.kill().toNanos() - (System.nanoTime() - started);
                if (left <= 0) throw new IOException("the output drain for process " + process.pid() + " did not terminate");
                try {
                    TimeUnit.NANOSECONDS.timedJoin(drain, left);
                } catch (InterruptedException e) {
                    interrupted[0] = true;
                }
            }
        } finally {
            if (interrupted[0]) Thread.currentThread().interrupt();
        }
    }

    private void closeInput() {
        try {
            process.getOutputStream().close();
        } catch (IOException e) {
            // Already closed, or the child is gone: either way the child has been told.
        }
    }

    private boolean waitFor(Duration bound, boolean[] interrupted) {
        long started = System.nanoTime();
        while (process.isAlive()) {
            long remaining = bound.toNanos() - (System.nanoTime() - started);
            if (remaining <= 0) return false;
            try {
                if (process.waitFor(remaining, TimeUnit.NANOSECONDS)) return true;
            } catch (InterruptedException e) {
                interrupted[0] = true;
            }
        }
        return true;
    }
}
