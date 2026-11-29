// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.out;

import java.util.Map;

/**
 * Creates a {@link ClusterBackend} by name. This is only the contract. Finding providers
 * (for example with {@code ServiceLoader}) is composition-root work and does not happen in
 * the application or domain.
 */
public interface BackendProvider {

    /** The name a caller selects this backend by, such as {@code "inmemory-stub"}. */
    String name();

    ClusterBackend create(Map<String, String> config);

    /**
     * As {@link #create(Map)}, for a provider that starts something which outlives a session (a
     * process, say): it hands that to the {@code scope}, whose owner closes it on shutdown. A
     * provider with nothing of the kind need not override this.
     */
    default ClusterBackend create(Map<String, String> config, ResourceScope scope) {
        return create(config);
    }
}
