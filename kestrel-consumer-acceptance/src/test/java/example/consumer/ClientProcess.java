// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package example.consumer;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/** The {@link ClientApp} as a child process, and what it has told us about its work. */
final class ClientProcess implements AutoCloseable {

    private final Process process;
    private final Writer commands;
    private final Set<Long> acknowledged = ConcurrentHashMap.newKeySet();
    private final Set<Long> read = ConcurrentHashMap.newKeySet();
    private final Deque<String> tail = new ArrayDeque<>();
    private final CompletableFuture<Long> running = new CompletableFuture<>();
    private volatile CompletableFuture<Long> marked = new CompletableFuture<>();
    private final CompletableFuture<long[]> done = new CompletableFuture<>();

    ClientProcess(String bootstrap) throws IOException {
        String java = Path.of(System.getProperty("java.home"), "bin", System.getProperty("os.name").toLowerCase().contains("win") ? "java.exe" : "java").toString();
        process = new ProcessBuilder(java, "-cp", System.getProperty("java.class.path"), ClientApp.class.getName(), bootstrap)
                .redirectErrorStream(true)
                .start();
        commands = new OutputStreamWriter(process.getOutputStream(), StandardCharsets.UTF_8);
        Thread reader = new Thread(this::readOutput, "client-process-output");
        reader.setDaemon(true);
        reader.start();
    }

    private void readOutput() {
        try (BufferedReader in = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
            for (String line = in.readLine(); line != null; line = in.readLine()) {
                if (line.startsWith("ACK ")) {
                    acknowledged.add(Long.parseLong(line.substring(4)));
                } else if (line.startsWith("READ ")) {
                    read.add(Long.parseLong(line.substring(5)));
                } else if (line.equals("RUNNING")) {
                    running.complete(0L);
                } else if (line.startsWith("MARKED ")) {
                    marked.complete(Long.parseLong(line.substring(7)));
                } else if (line.startsWith("DONE ")) {
                    String[] parts = line.split(" ");
                    done.complete(new long[] {Long.parseLong(parts[1]), Long.parseLong(parts[2])});
                } else {
                    synchronized (tail) {
                        if (tail.size() == 60) {
                            tail.removeFirst();
                        }
                        tail.addLast(line);
                    }
                }
            }
        } catch (IOException e) {
            // The process is gone; whatever was waited for fails with its output.
        } finally {
            IllegalStateException gone = new IllegalStateException("the client process exited: " + output());
            running.completeExceptionally(gone);
            marked.completeExceptionally(gone);
            done.completeExceptionally(gone);
        }
    }

    String output() {
        synchronized (tail) {
            return String.join("\n", tail) + "\n(acknowledged " + acknowledged.size() + ", read " + read.size() + ")";
        }
    }

    Set<Long> acknowledged() {
        return acknowledged;
    }

    Set<Long> read() {
        return read;
    }

    void awaitRunning(Duration bound) throws Exception {
        running.get(bound.toMillis(), TimeUnit.MILLISECONDS);
    }

    /** The first sequence the client sends after this call. */
    long mark(Duration bound) throws Exception {
        marked = new CompletableFuture<>();
        send("MARK");
        return marked.get(bound.toMillis(), TimeUnit.MILLISECONDS);
    }

    /** Stops the producer and returns how many records were sent and how many failed. */
    long[] stopProducing(Duration bound) throws Exception {
        send("STOP");
        return done.get(bound.toMillis(), TimeUnit.MILLISECONDS);
    }

    private synchronized void send(String command) throws IOException {
        commands.write(command + "\n");
        commands.flush();
    }

    long count(Set<Long> sequences, long from) {
        return sequences.stream().filter(s -> s >= from).count();
    }

    /** Waits for a condition the client's own progress decides; the bound is how long a failure may take. */
    void await(BooleanSupplier condition, java.util.function.Supplier<String> failure, Duration bound) throws InterruptedException {
        long deadline = System.nanoTime() + bound.toNanos();
        while (!condition.getAsBoolean()) {
            if (done.isCompletedExceptionally() || !process.isAlive()) {
                throw new AssertionError("the client process stopped: " + output());
            }
            if (System.nanoTime() > deadline) {
                throw new AssertionError(failure.get() + "\n" + output());
            }
            Thread.sleep(20);
        }
    }

    @Override
    public void close() {
        try {
            send("EXIT");
            commands.close();
        } catch (IOException e) {
            // already gone
        }
        try {
            if (!process.waitFor(15, TimeUnit.SECONDS)) {
                process.destroyForcibly();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            process.destroyForcibly();
        }
    }
}
