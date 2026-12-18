// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import studio.goodlabs.kafka.kestrel.application.port.Spi;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;

/**
 * Immutable local allowlist of managed executor providers, shared by the two composition roots (the Java facade and the
 * host). Registration is explicit and local: there is no remote loading of a class, path or command, no global discovery,
 * no automatic selection and no fallback from one provider to another. A provider declaration is a claim about identity
 * and client profile, never proof of backend capability or of traffic.
 */
@Spi
public final class ManagedExecutorRegistry {
    private static final ManagedExecutorRegistry EMPTY = new ManagedExecutorRegistry(Map.of());
    private final Map<ActorExecutorProvider.Reference, Registered> providers;

    private record Registered(ActorExecutorProvider provider, ActorExecutorProvider.Descriptor descriptor) {}

    private ManagedExecutorRegistry(Map<ActorExecutorProvider.Reference, Registered> providers) { this.providers = providers; }

    /** No provider: the default of every composition root, so no implicit executor exists. */
    public static ManagedExecutorRegistry empty() { return EMPTY; }

    /** Snapshot each descriptor once; reject a null provider or descriptor and duplicate exact references. */
    public static ManagedExecutorRegistry of(List<ActorExecutorProvider> providers) {
        Objects.requireNonNull(providers, "providers");
        var registered = new LinkedHashMap<ActorExecutorProvider.Reference, Registered>();
        for (var provider : providers) {
            Objects.requireNonNull(provider, "provider");
            var descriptor = Objects.requireNonNull(provider.descriptor(), "provider descriptor");
            if (registered.putIfAbsent(descriptor.reference(), new Registered(provider, descriptor)) != null)
                throw new IllegalArgumentException("duplicate managed executor " + descriptor.reference().id() + "@" + descriptor.reference().revision());
        }
        return registered.isEmpty() ? EMPTY : new ManagedExecutorRegistry(Map.copyOf(registered));
    }

    /** The registered descriptors, sorted by reference (id, then revision): a deterministic bounded snapshot. */
    public List<ActorExecutorProvider.Descriptor> descriptors() {
        var all = new ArrayList<>(providers.values().stream().map(Registered::descriptor).toList());
        all.sort(Comparator.comparing((ActorExecutorProvider.Descriptor d) -> d.reference().id()).thenComparing(d -> d.reference().revision()));
        return List.copyOf(all);
    }

    /** The registered descriptor of an exact reference; an unknown reference is {@link NoSuchElementException}. */
    public ActorExecutorProvider.Descriptor descriptor(ActorExecutorProvider.Reference reference) {
        return registered(reference).descriptor();
    }

    /**
     * A fresh, resource-free executor of the exact registered provider. An unknown reference is
     * {@link NoSuchElementException}; an executor whose actual client profile differs from the registered declaration is
     * refused before any client or backend exists ({@link IllegalStateException}).
     */
    public OperationBinding create(ActorExecutorProvider.Reference reference) {
        var registered = registered(reference);
        var executor = Objects.requireNonNull(registered.provider().create(), "provider executor");
        if (!registered.descriptor().clientProfile().equals(executor.clientProfile()))
            throw new IllegalStateException("managed executor " + reference.id() + "@" + reference.revision()
                    + " creates an executor whose client profile differs from its declared profile");
        return executor;
    }

    private Registered registered(ActorExecutorProvider.Reference reference) {
        Objects.requireNonNull(reference, "reference");
        var registered = providers.get(reference);
        if (registered == null) throw new NoSuchElementException("unknown managed executor " + reference.id() + "@" + reference.revision());
        return registered;
    }
}
