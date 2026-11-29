// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.inmemory;

import studio.goodlabs.kafka.kestrel.application.port.out.BackendProvider;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import java.util.Map;

/** Registered through {@code META-INF/services}; the composition root discovers it. */
public final class InMemoryBackendProvider implements BackendProvider {

    public static final String NAME = "inmemory-stub";

    @Override
    public String name() {
        return NAME;
    }

    @Override
    public ClusterBackend create(Map<String, String> config) {
        return new InMemoryBackend();
    }
}
