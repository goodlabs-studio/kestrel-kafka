// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.grpc;

import java.time.Duration;
import java.util.Objects;

/**
 * How long the adapter waits for the backend, and how it introduces itself during version
 * negotiation. A call that exceeds its deadline is a {@code BackendError.Timeout}: an
 * infrastructure problem, never a scenario deadline.
 *
 * @param callTimeout the deadline of every control call except starting a session
 * @param startTimeout the deadline of starting a session, which provisions a cluster
 * @param clientName reported to the backend for diagnostics
 * @param clientVersion reported to the backend for diagnostics
 */
public record GrpcBackendOptions(Duration callTimeout, Duration startTimeout, String clientName, String clientVersion) {

    public GrpcBackendOptions {
        Objects.requireNonNull(callTimeout, "callTimeout");
        Objects.requireNonNull(startTimeout, "startTimeout");
        Objects.requireNonNull(clientName, "clientName");
        Objects.requireNonNull(clientVersion, "clientVersion");
        if (callTimeout.isZero() || callTimeout.isNegative() || startTimeout.isZero() || startTimeout.isNegative()) {
            throw new IllegalArgumentException("timeouts must be positive");
        }
    }

    public static GrpcBackendOptions defaults() {
        return new GrpcBackendOptions(Duration.ofSeconds(30), Duration.ofSeconds(60), "kestrel-java", "unknown");
    }

    public GrpcBackendOptions withCallTimeout(Duration timeout) {
        return new GrpcBackendOptions(timeout, startTimeout, clientName, clientVersion);
    }

    public GrpcBackendOptions withStartTimeout(Duration timeout) {
        return new GrpcBackendOptions(callTimeout, timeout, clientName, clientVersion);
    }
}
