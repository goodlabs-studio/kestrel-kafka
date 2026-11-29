// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.grpc.internal.launcher;

import io.grpc.ManagedChannel;
import java.io.IOException;
import java.util.concurrent.TimeUnit;

/**
 * A control plane the caller says is already running. Only a loopback address is accepted, because
 * the control plane has no authentication or TLS; the launcher never starts or stops what is behind
 * it, and closing the link drops the channel and nothing else.
 */
public final class AddressLink implements ControlLink {

    private final ManagedChannel channel;
    private volatile boolean closed;

    private AddressLink(ManagedChannel channel) {
        this.channel = channel;
    }

    /** @throws IOException if the address is not host:port or not loopback */
    public static AddressLink to(String address) throws IOException {
        KfakeSidecar.HostPort target;
        try {
            target = KfakeSidecar.HostPort.parse(address).verifiedLoopback();
        } catch (IOException e) {
            throw new IOException("the control address " + address + " is not accepted: " + e.getMessage()
                    + "; the control plane has no authentication or TLS, so only a loopback address is accepted", e);
        }
        return new AddressLink(KfakeSidecar.channelTo(target));
    }

    @Override
    public ManagedChannel channel() {
        return channel;
    }

    @Override
    public boolean usable() {
        return !closed && !channel.isShutdown();
    }

    @Override
    public void close() {
        closed = true;
        channel.shutdownNow();
        try {
            channel.awaitTermination(2, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
