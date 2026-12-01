// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.grpc.internal.launcher;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import java.io.IOException;
import java.net.InetAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.TimeUnit;
import studio.goodlabs.kafka.kestrel.adapters.grpc.GrpcClusterBackend;

/**
 * A running kfake sidecar and the channel to its control plane: the {@link ManagedProcess} that
 * keeps it alive and bounded, plus the proof that it is the backend we think it is. It is the
 * resource a registry owns (ADR-0014, C2), and closing it stops the process.
 *
 * <p>The control plane has no authentication or TLS, so it is <b>loopback only</b> (ADR-0010,
 * ADR-0014 E): the launcher asks for a loopback address and refuses, and stops, a process that says
 * it listens anywhere else. Nothing here exposes the address or the channel beyond the adapter.
 */
public final class KfakeSidecar implements ControlLink {

    private final ManagedProcess process;
    private final ManagedChannel channel;
    private volatile boolean closed;

    private KfakeSidecar(ManagedProcess process, ManagedChannel channel) {
        this.process = process;
        this.channel = channel;
    }

    /**
     * How a sidecar is launched. What changes how the process runs is part of {@link #key()}, which
     * decides whether a request can share a process another one started.
     *
     * @param executable an explicit executable; empty for the one packaged on the classpath
     * @param cacheDir where a packaged executable is extracted and verified
     * @param retention events a session keeps, when set
     * @param startupTimeout how long to wait for the sidecar to say it is ready
     */
    public record Spec(Optional<Path> executable, Path cacheDir, OptionalInt retention, Duration startupTimeout) {
        public Spec {
            Objects.requireNonNull(executable, "executable");
            Objects.requireNonNull(cacheDir, "cacheDir");
            Objects.requireNonNull(retention, "retention");
            Objects.requireNonNull(startupTimeout, "startupTimeout");
        }

        public String key() {
            return executable.map(path -> "explicit:" + path.toAbsolutePath().normalize()).orElse("packaged")
                    + "|retention=" + (retention.isPresent() ? retention.getAsInt() : "default");
        }
    }

    /**
     * Resolves the executable (verified, if packaged) and launches it: loopback, told to exit when
     * its standard input ends.
     *
     * @throws IOException naming what went wrong: no sidecar for the platform, an integrity failure,
     *     a launch that failed or was not ready, a control plane beyond loopback, a failed negotiation
     */
    public static KfakeSidecar launch(Spec spec) throws IOException {
        Path executable;
        if (spec.executable().isPresent()) {
            executable = spec.executable().get();
            if (!Files.isRegularFile(executable)) {
                throw new IOException("the sidecar executable " + executable + " does not exist");
            }
        } else {
            executable = SidecarExecutables.resolve(
                    KfakeSidecar.class.getClassLoader(), SidecarExecutables.currentPlatform(), spec.cacheDir());
        }
        List<String> command = new ArrayList<>(List.of(
                executable.toString(), "--listen", "127.0.0.1:0", "--exit-on-stdin-eof"));
        spec.retention().ifPresent(events -> {
            command.add("--retention");
            command.add(Integer.toString(events));
        });
        return launch(command, spec.startupTimeout(), ManagedProcess.Bounds.defaults());
    }

    /**
     * Starts the sidecar with {@code command}, waits until it says where it listens, and negotiates
     * the control protocol with it. Whatever fails stops what was started.
     *
     * @throws IOException if it cannot be started, is not ready in time, listens beyond loopback, or
     *     cannot be negotiated with
     */
    static KfakeSidecar launch(List<String> command, Duration startupTimeout, ManagedProcess.Bounds bounds)
            throws IOException {
        ManagedProcess process = ManagedProcess.start(command, "listening ", startupTimeout, bounds);
        try {
            String address = process.readyValue();
            HostPort controlPlane;
            try {
                controlPlane = HostPort.parse(address).verifiedLoopback();
            } catch (IOException e) {
                throw new IOException("the sidecar reported a control address that cannot be trusted (" + address
                        + "): " + e.getMessage() + "; the control plane has no authentication or TLS, so it was stopped", e);
            }
            ManagedChannel channel = channelTo(controlPlane);
            try {
                GrpcClusterBackend.connect(channel);
            } catch (RuntimeException e) {
                shutDown(channel);
                throw new IOException("the sidecar at " + address + " did not negotiate the control protocol: " + e.getMessage()
                        + "\nits output:\n" + process.diagnostics(), e);
            }
            return new KfakeSidecar(process, channel);
        } catch (IOException | RuntimeException e) {
            try {
                process.close();
            } catch (IOException suppressed) {
                e.addSuppressed(suppressed);
            }
            throw e;
        }
    }

    @Override
    public ManagedChannel channel() {
        return channel;
    }

    @Override
    public boolean usable() {
        return !closed && process.isAlive() && !channel.isShutdown();
    }

    @Override
    public boolean confirmedOwnerDeath() {
        return !process.isAlive();
    }

    long pid() {
        return process.pid();
    }

    boolean terminatedForcibly() {
        return process.terminatedForcibly();
    }

    String diagnostics() {
        return process.diagnostics();
    }

    /** Closes the channel, then stops the process within its bounds; a process that cannot be stopped stays owned. */
    @Override
    public synchronized void close() throws IOException {
        shutDown(channel);
        process.close();
        closed = true;
    }

    /**
     * A plaintext channel to a control plane, which must already be {@link HostPort#verifiedLoopback()}:
     * it connects to that numeric address, so a name is never resolved a second time into somewhere else.
     */
    static ManagedChannel channelTo(HostPort target) throws IOException {
        if (!target.isLoopbackLiteral()) {
            throw new IOException("refusing to open a plaintext control channel to " + target.host() + ": it is not a verified loopback address");
        }
        try {
            return ManagedChannelBuilder.forAddress(target.host(), target.port()).usePlaintext().build();
        } catch (io.grpc.ManagedChannelProvider.ProviderNotFoundException e) {
            throw new IOException("no gRPC channel transport is on the classpath, so the sidecar cannot be reached: "
                    + "add io.grpc:grpc-netty-shaded (kestrel-backend-kfake brings it)", e);
        }
    }

    private static void shutDown(ManagedChannel channel) {
        channel.shutdownNow();
        try {
            channel.awaitTermination(2, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** A host and port as the sidecar prints them: {@code 127.0.0.1:5000}, {@code [::1]:5000}, {@code localhost:5000}. */
    public record HostPort(String host, int port) {

        public static HostPort parse(String address) throws IOException {
            int colon = address.lastIndexOf(':');
            if (colon <= 0 || colon == address.length() - 1) {
                throw new IOException("the sidecar reported an address that is not host:port: " + address);
            }
            String host = address.substring(0, colon);
            if (host.startsWith("[") && host.endsWith("]")) {
                host = host.substring(1, host.length() - 1);
            }
            try {
                return new HostPort(host, Integer.parseInt(address.substring(colon + 1)));
            } catch (NumberFormatException e) {
                throw new IOException("the sidecar reported an address with no valid port: " + address, e);
            }
        }

        private static boolean isLiteral(String host) {
            return host.matches("[0-9.]+") || host.contains(":");
        }

        /** True only for a numeric loopback address; a name is never trusted by its spelling. */
        public boolean isLoopbackLiteral() {
            if (!isLiteral(host)) {
                return false;
            }
            try {
                return InetAddress.getByName(host).isLoopbackAddress();
            } catch (IOException e) {
                return false;
            }
        }

        /**
         * This address as a numeric loopback address, or an error. A numeric address must itself be
         * loopback. {@code localhost} is resolved once, here, and accepted only if <em>every</em>
         * address it resolves to is loopback; the connection then uses the numeric address, so
         * whatever the name means later cannot redirect it. Any other name is refused.
         */
        public HostPort verifiedLoopback() throws IOException {
            return verifiedLoopback(InetAddress::getAllByName);
        }

        /** As {@link #verifiedLoopback()}, with the resolution given, so it can be tested. */
        public HostPort verifiedLoopback(Resolver resolver) throws IOException {
            if (isLiteral(host)) {
                if (!isLoopbackLiteral()) {
                    throw new IOException(host + " is not a loopback address");
                }
                return this;
            }
            if (!host.equals("localhost")) {
                throw new IOException(host + " is not a loopback address (only a numeric loopback address or localhost is accepted)");
            }
            InetAddress[] resolved = resolver.resolve(host);
            InetAddress chosen = null;
            for (InetAddress candidate : resolved) {
                if (!candidate.isLoopbackAddress()) {
                    throw new IOException("localhost resolves to " + candidate.getHostAddress() + ", which is not a loopback address");
                }
                if (chosen == null || candidate instanceof java.net.Inet4Address) {
                    chosen = chosen instanceof java.net.Inet4Address ? chosen : candidate;
                }
            }
            if (chosen == null) {
                throw new IOException("localhost does not resolve to any address");
            }
            return new HostPort(chosen.getHostAddress(), port);
        }

        /** Name resolution, replaceable in a test. */
        @FunctionalInterface
        public interface Resolver {
            InetAddress[] resolve(String host) throws IOException;
        }
    }
}
