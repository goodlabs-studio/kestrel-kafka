// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.junit5;

import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendProvider;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ResourceScope;
import studio.goodlabs.kafka.kestrel.backends.inmemory.InMemoryBackend;

/**
 * A backend that shows what the extension did with its lifecycle. A provider is instantiated once per registry, so
 * the number of instances is the number of registries, and the one resource it hands to the scope shows whether
 * that registry was closed.
 */
public final class CountingBackendProvider implements BackendProvider {

    static final AtomicInteger REGISTRIES = new AtomicInteger();
    static final AtomicInteger CLOSED = new AtomicInteger();

    private final AtomicBoolean owned = new AtomicBoolean();

    public CountingBackendProvider() {
        REGISTRIES.incrementAndGet();
    }

    static void reset() {
        REGISTRIES.set(0);
        CLOSED.set(0);
    }

    @Override
    public String name() {
        return "counting";
    }

    @Override
    public ClusterBackend create(Map<String, String> config) {
        return new InMemoryBackend();
    }

    @Override
    public ClusterBackend create(Map<String, String> config, ResourceScope scope) {
        if (owned.compareAndSet(false, true)) {
            scope.own((AutoCloseable) CLOSED::incrementAndGet);
        }
        return create(config);
    }
}
