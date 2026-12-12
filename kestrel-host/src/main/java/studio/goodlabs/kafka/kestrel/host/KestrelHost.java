// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host;

import io.grpc.InsecureServerCredentials;
import io.grpc.Server;
import io.grpc.ServerInterceptors;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.Objects;
import java.util.List;
import studio.goodlabs.kafka.kestrel.api.ActorExecutorProvider;
import studio.goodlabs.kafka.kestrel.application.port.Spi;
import studio.goodlabs.kafka.kestrel.api.ManagedExecutorRegistry;
import java.util.concurrent.TimeUnit;
import studio.goodlabs.kafka.kestrel.host.internal.HostCore;
import studio.goodlabs.kafka.kestrel.host.internal.RemoteServices;
import studio.goodlabs.kafka.kestrel.host.internal.Verifier;

/**
 * The Java host of the remote control API ({@code kestrel.remote.v1}, ADR-0017): it serves the consumer contract over gRPC
 * on loopback and maps it, command by command, onto the same engine the Java API uses. A host crash loses the sessions it
 * owns by design; a restarted host has a new instance id and refuses requests that name the old one.
 *
 * <p>Closing the host seals admission, attempts to release every cluster it still owns and stops the listener. Failed release or
 * termination is reported to the caller. The registry it was given is
 * closed by whoever supplied it (the registry owns the sessions' lifetime, ADR-0014).
 */
public final class KestrelHost implements AutoCloseable {

    private final HostCore core;
    private final Server server;

    private KestrelHost(HostCore core, Server server) {
        this.core = core;
        this.server = server;
    }

    /**
     * Starts a host on a loopback port.
     *
     * @throws IllegalArgumentException if the principal's verifier is not {@code sha-256:<64 hex digits>}
     * @throws IOException if the port cannot be bound
     */
    public static KestrelHost start(HostOptions options) throws IOException {
        return start(options, ManagedExecutorRegistry.empty());
    }

    private static KestrelHost start(HostOptions options, ManagedExecutorRegistry managed) throws IOException {
        Objects.requireNonNull(options, "options");
        HostCore core = new HostCore(
                options.registry(), Verifier.parse(options.principalVerifier()), options.limits(), options.witnesses(), options.faults(), options.holds(),
                options.scenarios(), options.runLimits(), managed);
        NettyServerBuilder builder = NettyServerBuilder.forAddress(
                new InetSocketAddress(InetAddress.getLoopbackAddress(), options.port()), InsecureServerCredentials.create());
        RemoteServices.services(core)
                .forEach(service -> builder.addService(ServerInterceptors.intercept(service, RemoteServices.authentication())));
        Server server = builder.build().start();
        return new KestrelHost(core, server);
    }

    /**
     * Starts a host that serves managed execution through exactly these locally installed providers: an explicit allowlist,
     * with no remote loading of code, paths or commands and no global discovery. A duplicate exact reference is refused
     * ({@link IllegalArgumentException}). {@link #start(HostOptions)} registers none, so the managed-execution feature is not
     * advertised and a host never needs the optional adapter merely to start.
     */
    @Spi
    public static KestrelHost start(HostOptions options, List<ActorExecutorProvider> executors) throws IOException {
        Objects.requireNonNull(executors, "executors");
        return start(options, ManagedExecutorRegistry.of(executors));
    }

    /** The loopback port the host listens on. */
    public int port() {
        return server.getPort();
    }

    /** {@code host:port} of the listener, for a client to dial. */
    public String address() {
        return InetAddress.getLoopbackAddress().getHostAddress() + ":" + server.getPort();
    }

    /** Changes on every start: a request that names an old one is refused as a restart. */
    public String hostInstanceId() {
        return core.instanceId();
    }

    @Override
    public synchronized void close() {
        // Sessions first, so streams can drain. Stop the listener even when release fails.
        RuntimeException failure = null;
        try {
            core.releaseAll();
        } catch (RuntimeException releaseFailure) {
            failure = releaseFailure;
        } finally {
            server.shutdown();
            boolean interrupted = Thread.interrupted();
            try {
                if (!server.awaitTermination(5, TimeUnit.SECONDS)) {
                    server.shutdownNow();
                    if (!server.awaitTermination(5, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("host listener survived shutdown");
                    }
                }
            } catch (InterruptedException e) {
                server.shutdownNow();
                interrupted = true;
                IllegalStateException listenerFailure = new IllegalStateException("host listener termination was interrupted", e);
                if (failure == null) failure = listenerFailure;
                else failure.addSuppressed(listenerFailure);
            } catch (RuntimeException listenerFailure) {
                if (failure == null) failure = listenerFailure;
                else failure.addSuppressed(listenerFailure);
            } finally {
                if (interrupted) Thread.currentThread().interrupt();
            }
        }
        if (failure != null) throw failure;
    }
}
