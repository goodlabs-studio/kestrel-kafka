// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.grpc.internal.launcher;

import java.io.IOException;
import java.io.PrintStream;

/**
 * A child process that behaves like a sidecar in the ways a launcher must cope with, chosen by its
 * first argument. Run through {@link #command(String)} so a test needs no Go toolchain.
 */
public final class StubChild {

    private StubChild() {}

    static java.util.List<String> command(String mode) {
        String jvm = java.nio.file.Path.of(System.getProperty("java.home"), "bin", "java").toString();
        return java.util.List.of(jvm, "-cp", System.getProperty("java.class.path"), StubChild.class.getName(), mode);
    }

    public static void main(String[] args) throws Exception {
        PrintStream out = System.out;
        switch (args[0]) {
            case "obedient" -> {
                out.println("listening 127.0.0.1:1");
                out.flush();
                waitForEndOfInput();
                out.println("bye");
            }
            case "deaf" -> {
                out.println("listening 127.0.0.1:1");
                out.flush();
                // Ignores its owner letting go: only being terminated stops it.
                while (true) {
                    Thread.sleep(1000);
                }
            }
            case "flood-before" -> {
                flood(out, 3_000_000);
                out.println("listening 127.0.0.1:1");
                out.flush();
                waitForEndOfInput();
            }
            case "flood-after" -> {
                out.println("listening 127.0.0.1:1");
                out.flush();
                flood(out, 3_000_000);
                out.println("flooded");
                out.flush();
                waitForEndOfInput();
            }
            case "longline-before" -> {
                unbrokenLine(out, 200_000_000);
                out.println("listening 127.0.0.1:1");
                out.flush();
                waitForEndOfInput();
            }
            case "longline-after" -> {
                out.println("listening 127.0.0.1:1");
                out.flush();
                unbrokenLine(out, 200_000_000);
                out.println("flooded");
                out.flush();
                waitForEndOfInput();
            }
            case "silent" -> {
                while (true) {
                    Thread.sleep(1000);
                }
            }
            case "crash" -> {
                out.println("boom: cannot start");
                out.flush();
                System.exit(3);
            }
            case "widened" -> {
                out.println("listening 0.0.0.0:5555");
                out.flush();
                waitForEndOfInput();
            }
            default -> throw new IllegalArgumentException("unknown mode " + args[0]);
        }
    }

    /** One line of this many characters with no newline until the end: a reader that waits for the line holds all of it. */
    private static void unbrokenLine(PrintStream out, int characters) {
        String chunk = "y".repeat(1_000_000);
        for (int written = 0; written < characters; written += chunk.length()) {
            out.print(chunk);
        }
        out.println();
        out.flush();
    }

    /** Output written without anybody reading it fills the pipe and blocks the writer. */
    private static void flood(PrintStream out, int bytes) {
        String line = "x".repeat(99);
        for (int written = 0; written < bytes; written += 100) {
            out.println(line);
        }
        out.flush();
    }

    private static void waitForEndOfInput() throws IOException {
        while (System.in.read() >= 0) {
            // Only the end of the stream means anything.
        }
    }
}
