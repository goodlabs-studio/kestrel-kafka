// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * The kfake sidecar as a child process, started the way a launcher would: it is told to listen on
 * a loopback port of its own choosing and prints the address it got. One process serves many
 * sessions, so a test class starts one and each test opens its own sessions on it.
 */
final class SidecarProcess implements AutoCloseable {

    private final Process process;
    private final List<String> log = new ArrayList<>();
    private final String controlAddress;
    private final String debugAddress;
    private final ManagedChannel channel;
    private final HttpClient http = HttpClient.newHttpClient();

    /** @param retention events a session keeps (the observation contracts need a small one) */
    SidecarProcess(int retention) {
        String executable = System.getProperty("kestrel.sidecar");
        if (executable == null) {
            throw new IllegalStateException("kestrel.sidecar is not set: run the tests through Gradle, which builds the sidecar");
        }
        try {
            // --exit-on-stdin-eof: the sidecar ends when this JVM does, however it ended (a build interrupted or killed leaves no sidecar
            // behind holding its executable open). The process's standard input stays an open pipe nobody writes to, so only its owner
            // dying closes it.
            process = new ProcessBuilder(executable, "--listen", "127.0.0.1:0", "--debug-listen", "127.0.0.1:0",
                            "--exit-on-stdin-eof", "--retention", Integer.toString(retention))
                    .redirectErrorStream(true)
                    .start();
        } catch (IOException e) {
            throw new IllegalStateException("could not start the sidecar " + executable, e);
        }
        CompletableFuture<String> control = new CompletableFuture<>();
        CompletableFuture<String> debug = new CompletableFuture<>();
        Thread reader = new Thread(() -> {
            try (BufferedReader in = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = in.readLine()) != null) {
                    synchronized (log) {
                        log.add(line);
                    }
                    if (line.startsWith("listening ")) {
                        control.complete(line.substring("listening ".length()));
                    } else if (line.startsWith("debug ")) {
                        debug.complete(line.substring("debug ".length()));
                    }
                }
            } catch (IOException e) {
                control.completeExceptionally(e);
            } finally {
                control.completeExceptionally(new IllegalStateException("the sidecar exited: " + output()));
            }
        }, "sidecar-output");
        reader.setDaemon(true);
        reader.start();
        try {
            controlAddress = control.get(30, TimeUnit.SECONDS);
            debugAddress = debug.get(30, TimeUnit.SECONDS);
        } catch (Exception e) {
            process.destroyForcibly();
            throw new IllegalStateException("the sidecar did not report its addresses: " + output(), e);
        }
        String[] hostPort = controlAddress.split(":");
        channel = ManagedChannelBuilder.forAddress(hostPort[0], Integer.parseInt(hostPort[1])).usePlaintext().build();
    }

    /** Where its control plane listens: a sidecar this fixture started, to be used by address. */
    String address() {
        return controlAddress;
    }

    ManagedChannel channel() {
        return channel;
    }

    /**
     * The sequence of the last event the sidecar recorded for the session (test support, not the protocol), answered once every
     * response that has reached a client of the session has been recorded: the sidecar waits for the responses it has written to
     * be recorded (its own write accounting, the wait a shutdown makes). That is the settled response watermark, not a stimulus-completion
     * boundary: a connection the sidecar closed or reset, a request still being processed, a response held, retained or withheld, or
     * a request never acknowledged is not counted and can be recorded after it answers. A test that needs such an effect waits for
     * that event by identity. A response
     * still unrecorded after the sidecar's bound is an error here, never a short boundary.
     */
    long lastRecordedSequence(String sessionId) {
        try {
            HttpResponse<String> response = http.send(
                    HttpRequest.newBuilder(URI.create("http://" + debugAddress + "/sessions/" + sessionId + "/settled")).build(),
                    HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() != 200) {
                throw new IllegalStateException("no latest sequence for " + sessionId + ": " + response.body());
            }
            return Long.parseLong(response.body().trim());
        } catch (IOException e) {
            throw new IllegalStateException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    String output() {
        synchronized (log) {
            return String.join("\n", log);
        }
    }

    @Override
    public void close() {
        channel.shutdownNow();
        process.destroy();
        try {
            if (!process.waitFor(10, TimeUnit.SECONDS)) {
                process.destroyForcibly();
            }
        } catch (InterruptedException e) {
            process.destroyForcibly();
            Thread.currentThread().interrupt();
        }
    }
}
