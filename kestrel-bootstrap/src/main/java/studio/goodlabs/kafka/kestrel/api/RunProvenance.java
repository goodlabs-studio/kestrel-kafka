// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Non-secret definition and execution identity. A report is not evidence of actual client traffic.
 *
 * <p>{@code definitionDigest} is the canonical {@code definition/v1} digest ({@code sha-256:<hex>}), the same text the remote host
 * reports for the same definition. It is empty only when the definition has none: a native definition (it holds a callback) or one
 * the canonical vocabulary does not carry. {@code implementationVersion} is the version the backend that runs it reports. It is empty
 * when the backend states it does not know it, and while the run has not yet created its backend (a run refused before provisioning
 * never does); it is never invented.
 */
public record RunProvenance(String definitionName, Optional<String> revision, Map<String, String> parameters,
        Optional<String> definitionDigest, String backend, Optional<String> implementationVersion,
        Optional<ActorExecutorProvider.Descriptor> managedExecutor) {
    /** The same identity with the backend's implementation version, once the run has learned it. */
    RunProvenance withImplementationVersion(Optional<String> version) {
        return new RunProvenance(definitionName, revision, parameters, definitionDigest, backend, version, managedExecutor);
    }

    public RunProvenance {
        Objects.requireNonNull(definitionName);
        Objects.requireNonNull(revision);
        parameters = Map.copyOf(parameters);
        Objects.requireNonNull(definitionDigest);
        Objects.requireNonNull(backend);
        Objects.requireNonNull(implementationVersion);
        Objects.requireNonNull(managedExecutor);
    }
}
