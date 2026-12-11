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
 *
 * <p>{@code lineage} is present for a definition that was composed or derived from another (#525 S6): the digest of the base and whether
 * the composition preserved the base's obligations and execution contract (an extension under a declared slot) or promised nothing
 * inherited (a derivation). It is a claim about where the definition came from, never that it inherits the base's guarantees, and
 * the definition's own digest is never the base's.
 */
public record RunProvenance(String definitionName, Optional<String> revision, Map<String, String> parameters,
        Optional<String> definitionDigest, String backend, Optional<String> implementationVersion,
        Optional<ActorExecutorProvider.Descriptor> managedExecutor,
        Optional<studio.goodlabs.kafka.kestrel.domain.scenario.Lineage> lineage) {
    /** The same identity with the backend's implementation version, once the run has learned it. */
    RunProvenance withImplementationVersion(Optional<String> version) {
        return new RunProvenance(definitionName, revision, parameters, definitionDigest, backend, version, managedExecutor, lineage);
    }

    public RunProvenance {
        Objects.requireNonNull(definitionName);
        Objects.requireNonNull(revision);
        parameters = Map.copyOf(parameters);
        Objects.requireNonNull(definitionDigest);
        Objects.requireNonNull(backend);
        Objects.requireNonNull(implementationVersion);
        Objects.requireNonNull(managedExecutor);
        Objects.requireNonNull(lineage);
    }
}
