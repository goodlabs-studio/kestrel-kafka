// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.spike;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Launches the Go spike broker (kestrel-backends/kfake/cmd/spike-broker) as a child process
 * and talks to it over its primitive stdin/stdout protocol. Closing it closes the cluster.
 */
final class SpikeBroker implements AutoCloseable {

    private static Path binary;

    private final Process process;
    private final BufferedWriter stdin;
    private final BufferedReader stdout;
    private final String bootstrapServers;

    private SpikeBroker(Process process, BufferedWriter stdin, BufferedReader stdout, String bootstrapServers) {
        this.process = process;
        this.stdin = stdin;
        this.stdout = stdout;
        this.bootstrapServers = bootstrapServers;
    }

    static SpikeBroker start(String... args) throws IOException, InterruptedException {
        List<String> command = new ArrayList<>(List.of(binary().toString()));
        command.addAll(List.of(args));
        Process process = new ProcessBuilder(command).redirectError(ProcessBuilder.Redirect.INHERIT).start();
        BufferedWriter stdin = new BufferedWriter(new OutputStreamWriter(process.getOutputStream(), StandardCharsets.UTF_8));
        BufferedReader stdout = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8));

        String listen = stdout.readLine();
        String ready = stdout.readLine();
        if (listen == null || !listen.startsWith("LISTEN ") || !"READY".equals(ready)) {
            process.destroyForcibly();
            throw new IllegalStateException("spike broker did not start: " + listen + " / " + ready);
        }
        return new SpikeBroker(process, stdin, stdout, listen.substring("LISTEN ".length()));
    }

    String bootstrapServers() {
        return bootstrapServers;
    }

    /** Sends one command and returns its single-line reply. */
    synchronized String command(String line) throws IOException {
        stdin.write(line);
        stdin.newLine();
        stdin.flush();
        String reply = stdout.readLine();
        if (reply == null) {
            throw new IOException("spike broker closed its output");
        }
        return reply;
    }

    int leader(String topic, int partition) throws IOException {
        return Integer.parseInt(command("leader " + topic + " " + partition));
    }

    long highWatermark(String topic, int partition) throws IOException {
        return Long.parseLong(command("hw " + topic + " " + partition));
    }

    int fired() throws IOException {
        return Integer.parseInt(command("fired"));
    }

    @Override
    public void close() {
        try {
            stdin.close();
            if (!process.waitFor(10, TimeUnit.SECONDS)) {
                process.destroyForcibly();
            }
        } catch (IOException e) {
            process.destroyForcibly();
        } catch (InterruptedException e) {
            process.destroyForcibly();
            Thread.currentThread().interrupt();
        }
    }

    /** Builds the Go binary once per JVM. */
    private static synchronized Path binary() throws IOException, InterruptedException {
        if (binary != null) {
            return binary;
        }
        File kfakeDir = new File(System.getProperty("kfake.dir"));
        String exe = System.getProperty("os.name").toLowerCase().contains("win") ? "spike-broker.exe" : "spike-broker";
        Path out = Path.of(System.getProperty("spike.build.dir"), exe).toAbsolutePath();
        Process build = new ProcessBuilder("go", "build", "-o", out.toString(), "./cmd/spike-broker")
                .directory(kfakeDir)
                .redirectErrorStream(true)
                .start();
        String output = new String(build.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        if (build.waitFor() != 0) {
            throw new IllegalStateException("go build failed (is Go on the PATH?):\n" + output);
        }
        binary = out;
        return binary;
    }
}
