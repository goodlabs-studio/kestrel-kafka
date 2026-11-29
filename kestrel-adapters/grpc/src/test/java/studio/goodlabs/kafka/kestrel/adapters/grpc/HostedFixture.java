// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.grpc;

import io.grpc.BindableService;
import io.grpc.ServerServiceDefinition;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import java.io.IOException;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;

/** A control-protocol server and a channel to it, in one process, torn down together. */
final class HostedFixture implements AutoCloseable {

    final HostedBackend host;
    final Server server;
    final ManagedChannel channel;

    HostedFixture(ClusterBackend backend) {
        this(new HostedBackend(backend));
    }

    /** A host that speaks control-protocol versions {@code min} to {@code max}, to show how a peer of another version is treated. */
    HostedFixture(ClusterBackend backend, int min, int max) {
        this(new HostedBackend(backend, "hosted-test-backend", "test", min, max));
    }

    HostedFixture(HostedBackend host) {
        this(host, host);
    }

    /** {@code service} is what is served, so a test can serve something other than a well-behaved host. */
    HostedFixture(HostedBackend host, BindableService service) {
        this(host, service.bindService());
    }

    HostedFixture(HostedBackend host, ServerServiceDefinition service) {
        this.host = host;
        String name = "kestrel-test-" + UUID.randomUUID();
        try {
            server = InProcessServerBuilder.forName(name).addService(service).build().start();
        } catch (IOException e) {
            throw new IllegalStateException("could not start the in-process server", e);
        }
        channel = InProcessChannelBuilder.forName(name).build();
    }

    GrpcClusterBackend connect() {
        return GrpcClusterBackend.connect(channel);
    }

    @Override
    public void close() {
        channel.shutdownNow();
        server.shutdownNow();
        try {
            channel.awaitTermination(5, TimeUnit.SECONDS);
            server.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
