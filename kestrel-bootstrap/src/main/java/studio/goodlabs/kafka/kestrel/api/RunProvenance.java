// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Proposed non-secret definition and execution identity. A report is not evidence of actual client traffic.
 * A digest is present only if the canonical digest contract has actually been satisfied. */
public record RunProvenance(String definitionName, Optional<String> revision, Map<String, String> parameters,
        Optional<String> definitionDigest, String backend, Optional<String> implementationVersion,
        Optional<ActorExecutorProvider.Descriptor> managedExecutor) {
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
