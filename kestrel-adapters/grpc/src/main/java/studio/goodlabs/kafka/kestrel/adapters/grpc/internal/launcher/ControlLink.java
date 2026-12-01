// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.grpc.internal.launcher;

import io.grpc.ManagedChannel;
import java.io.IOException;

/**
 * The way to a backend's control plane that a registry owns: the channel the adapter talks over,
 * and the end of the road for whatever stands behind it. For a sidecar KESTREL launched, closing
 * it stops the process. For an address the caller supplied, closing it only drops the channel: a
 * process the launcher did not start is never stopped by it (ADR-0008 C).
 */
public interface ControlLink extends AutoCloseable {

    ManagedChannel channel();

    /** False once it was closed or, for a launched process, once the process has exited. */
    boolean usable();

    /** True only for a process this link owns whose death has been confirmed by the OS. */
    default boolean confirmedOwnerDeath() { return false; }

    @Override
    void close() throws IOException;
}
