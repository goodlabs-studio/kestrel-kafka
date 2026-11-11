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
}
