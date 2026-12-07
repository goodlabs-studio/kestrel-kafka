// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.bootstrap;

import java.util.List;
import studio.goodlabs.kafka.kestrel.api.ActorExecutor;
import studio.goodlabs.kafka.kestrel.api.ActorExecutorProvider;

/** Proposed immutable local allowlist shared by the two composition roots. No remote loading. */
public final class ManagedExecutorRegistry {
    private ManagedExecutorRegistry() {}

    /** Reject duplicate exact references and invalid descriptors before accepting registrations. */
    public static ManagedExecutorRegistry of(List<ActorExecutorProvider> providers) {
        throw new UnsupportedOperationException("proposed managed provider registry is not implemented");
    }

    public List<ActorExecutorProvider.Descriptor> descriptors() {
        throw new UnsupportedOperationException("proposed managed provider discovery is not implemented");
    }

    /** Resolve an exact reference; refuse unknown providers and profile mismatch before provisioning. */
    public ActorExecutor create(ActorExecutorProvider.Reference reference) {
        throw new UnsupportedOperationException("proposed managed provider resolution is not implemented");
    }
}
