package studio.goodlabs.kafka.kestrel.bootstrap;

import studio.goodlabs.kafka.kestrel.application.port.out.BackendProvider;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.TreeSet;

/** The backends available to this process, looked up by name. Discovery lives here, not in the core. */
public final class BackendRegistry {

    private final Map<String, BackendProvider> providers;

    private BackendRegistry(Map<String, BackendProvider> providers) {
        this.providers = providers;
    }

    /** Finds every {@link BackendProvider} on the classpath through {@link ServiceLoader}. */
    public static BackendRegistry discover() {
        return of(ServiceLoader.load(BackendProvider.class));
    }

    /** A registry over exactly these providers. Duplicate names are rejected. */
    public static BackendRegistry of(Iterable<? extends BackendProvider> found) {
        Map<String, BackendProvider> byName = new LinkedHashMap<>();
        for (BackendProvider provider : found) {
            BackendProvider previous = byName.put(provider.name(), provider);
            if (previous != null) {
                throw new IllegalStateException("two backends are registered under the name '" + provider.name()
                        + "': " + previous.getClass().getName() + " and " + provider.getClass().getName());
            }
        }
        return new BackendRegistry(byName);
    }

    public Set<String> names() {
        return new TreeSet<>(providers.keySet());
    }

    /**
     * @throws IllegalArgumentException if no backend has that name; the message lists the available ones
     */
    public ClusterBackend create(String name, Map<String, String> config) {
        BackendProvider provider = providers.get(name);
        if (provider == null) {
            throw new IllegalArgumentException("no backend named '" + name + "'; available: " + names());
        }
        return provider.create(config);
    }
}
