// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.grpc;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.time.format.DateTimeParseException;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.WeakHashMap;
import studio.goodlabs.kafka.kestrel.adapters.grpc.internal.launcher.AddressLink;
import studio.goodlabs.kafka.kestrel.adapters.grpc.internal.launcher.ControlLink;
import studio.goodlabs.kafka.kestrel.adapters.grpc.internal.launcher.KfakeSidecar;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendProvider;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityResolution;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ResourceScope;
import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirement;

/**
 * The kfake backend as a {@link BackendProvider} named {@code kfake} (ADR-0014 C). With no address
 * configured it <b>launches the packaged sidecar</b> on first use, verified against the checksum
 * the artifact embeds, and shares it among the backends of one registry that would launch the same
 * process; the registry that owns the scope it is created in stops it on shutdown. Two registries
 * never share a process.
 *
 * <p>Options (anything else is rejected, so a typo cannot be silently ignored):
 *
 * <table>
 *   <caption>Provider options</caption>
 *   <tr><td>{@code address}</td><td>{@code host:port} of a sidecar that is already running; loopback
 *       only, and never started, stopped or shared with a launched one</td></tr>
 *   <tr><td>{@code executable}</td><td>a sidecar executable to launch instead of the packaged one (not
 *       verified: it is yours)</td></tr>
 *   <tr><td>{@code retention}</td><td>events a session keeps; changes how the process runs, so it is not
 *       shared with a process started without it</td></tr>
 *   <tr><td>{@code startup-timeout}</td><td>ISO-8601 duration to wait for the launched sidecar; default
 *       {@code PT30S}</td></tr>
 *   <tr><td>{@code cache-dir}</td><td>where the packaged executable is extracted</td></tr>
 *   <tr><td>{@code call-timeout}, {@code start-timeout}</td><td>ISO-8601 durations of control calls (see
 *       {@link GrpcBackendOptions})</td></tr>
 * </table>
 *
 * <p>The launcher offers no way to widen the control plane: it is loopback only.
 */
public final class KfakeBackendProvider implements BackendProvider {

    public static final String NAME = "kfake";

    private static final Set<String> KNOWN = Set.of(
            "address", "executable", "retention", "startup-timeout", "cache-dir", "call-timeout", "start-timeout");

    /** The links of each registry, by what makes a process different; scopes are not shared. */
    private final Map<ResourceScope, Map<String, ControlLink>> links = new WeakHashMap<>();

    @Override
    public String name() {
        return NAME;
    }

    /** Only for an {@code address}: a launched process needs an owner, which is a registry's scope. */
    @Override
    public ClusterBackend create(Map<String, String> config) {
        Config parsed = Config.parse(config);
        if (parsed.address().isEmpty()) {
            throw new IllegalStateException(
                    "a kfake backend that launches the sidecar needs an owner to stop it: create it through a BackendRegistry");
        }
        return new KfakeBackend(parsed, ResourceScope.unowned(), new HashMap<>());
    }

    @Override
    public ClusterBackend create(Map<String, String> config, ResourceScope scope) {
        Config parsed = Config.parse(config);
        Map<String, ControlLink> shared;
        synchronized (links) {
            shared = links.computeIfAbsent(scope, ignored -> new HashMap<>());
        }
        return new KfakeBackend(parsed, scope, shared);
    }

    private record Config(
            Optional<String> address,
            Optional<Path> executable,
            OptionalInt retention,
            Duration startupTimeout,
            Path cacheDir,
            GrpcBackendOptions options) {

        static Config parse(Map<String, String> config) {
            for (String key : config.keySet()) {
                if (!KNOWN.contains(key)) {
                    throw new IllegalArgumentException("unknown kfake option '" + key + "'; known: " + new java.util.TreeSet<>(KNOWN));
                }
            }
            Optional<String> address = Optional.ofNullable(config.get("address"));
            Optional<Path> executable = Optional.ofNullable(config.get("executable")).map(Path::of);
            if (address.isPresent()) {
                if (executable.isPresent() || config.containsKey("retention") || config.containsKey("startup-timeout")
                        || config.containsKey("cache-dir")) {
                    throw new IllegalArgumentException("a running sidecar is used as it is: 'address' cannot be combined "
                            + "with the options that decide how a sidecar is launched");
                }
                try {
                    KfakeSidecar.HostPort.parse(address.get()).verifiedLoopback();
                } catch (IOException e) {
                    throw new IllegalArgumentException("the control address " + address.get() + " is not accepted: "
                            + e.getMessage() + "; the control plane has no authentication or TLS, so only a loopback "
                            + "address is accepted", e);
                }
            }
            OptionalInt retention = OptionalInt.empty();
            if (config.containsKey("retention")) {
                try {
                    int events = Integer.parseInt(config.get("retention"));
                    if (events < 0) {
                        throw new NumberFormatException("negative");
                    }
                    retention = OptionalInt.of(events);
                } catch (NumberFormatException e) {
                    throw new IllegalArgumentException("retention must be a non-negative number of events: " + config.get("retention"));
                }
            }
            GrpcBackendOptions options = GrpcBackendOptions.defaults();
            if (config.containsKey("call-timeout")) {
                options = options.withCallTimeout(duration(config, "call-timeout"));
            }
            if (config.containsKey("start-timeout")) {
                options = options.withStartTimeout(duration(config, "start-timeout"));
            }
            Duration startup = config.containsKey("startup-timeout") ? duration(config, "startup-timeout") : Duration.ofSeconds(30);
            Path cache = Optional.ofNullable(config.get("cache-dir")).map(Path::of)
                    .orElseGet(() -> Path.of(
                            System.getProperty("java.io.tmpdir"),
                            "kestrel-sidecar-cache-" + System.getProperty("user.name", "user").replaceAll("[^A-Za-z0-9_.-]", "_")));
            return new Config(address, executable, retention, startup, cache, options);
        }

        private static Duration duration(Map<String, String> config, String key) {
            try {
                Duration value = Duration.parse(config.get(key));
                if (value.isZero() || value.isNegative()) {
                    throw new IllegalArgumentException(key + " must be positive: " + config.get(key));
                }
                return value;
            } catch (DateTimeParseException e) {
                throw new IllegalArgumentException(key + " must be an ISO-8601 duration such as PT30S: " + config.get(key), e);
            }
        }

        KfakeSidecar.Spec spec() {
            return new KfakeSidecar.Spec(executable, cacheDir, retention, startupTimeout);
        }

        String key() {
            return address.map(a -> "address:" + a).orElseGet(() -> spec().key());
        }
    }

    /**
     * Talks to whichever process serves this configuration, launching it the first time it is needed
     * and again if it has exited. Every failure to get one is a typed backend error, so it ends a
     * scenario or an opening as an infrastructure problem and never as a pass.
     */
    private static final class KfakeBackend implements ClusterBackend {

        private final Config config;
        private final ResourceScope scope;
        private final Map<String, ControlLink> shared;
        private GrpcClusterBackend backend;
        private ControlLink backendLink;

        KfakeBackend(Config config, ResourceScope scope, Map<String, ControlLink> shared) {
            this.config = config;
            this.scope = scope;
            this.shared = shared;
        }

        private ControlLink link() {
            // One launch at a time per registry: two first openings start one process, not two. The
            // lock is the provider's own and is held only while a process starts, bounded by its startup timeout.
            synchronized (shared) {
                ControlLink existing = shared.get(config.key());
                if (existing != null && existing.usable()) {
                    return existing;
                }
                ControlLink fresh;
                try {
                    // Release the old link before replacement. An unsuccessful release remains owned.
                    if (existing != null) existing.close();
                    fresh = config.address().isPresent()
                            ? AddressLink.to(config.address().get())
                            : KfakeSidecar.launch(config.spec());
                } catch (IOException e) {
                    throw new BackendError.TransportFailure(
                            "the kfake backend could not be reached: " + e.getMessage(), e);
                }
                // Handed over at once: a registry that is shutting down closes it and refuses it.
                scope.own(fresh);
                shared.put(config.key(), fresh);
                return fresh;
            }
        }

        private synchronized GrpcClusterBackend backend() {
            ControlLink current = link();
            if (backend == null || backendLink != current) {
                backend = GrpcClusterBackend.connect(current.channel(), config.options(), current::confirmedOwnerDeath);
                backendLink = current;
            }
            return backend;
        }

        @Override
        public BackendCapabilities capabilities() {
            return backend().capabilities();
        }

        /** The sidecar's own version, from the negotiation; unknown (empty) when the sidecar cannot be reached, which the run itself reports. */
        @Override
        public java.util.Optional<String> implementationVersion() {
            try {
                return backend().implementationVersion();
            } catch (BackendError unreachable) {
                return java.util.Optional.empty();
            }
        }

        @Override
        public CompatibilityResolution resolveCompatibility(
                ClusterSpecification spec, Set<CompatibilityRequirement> brokerRequirements) {
            return backend().resolveCompatibility(spec, brokerRequirements);
        }

        @Override
        public PreflightResult preflight(ClusterSpecification spec, Set<CapabilityRequirement> required) {
            return backend().preflight(spec, required);
        }

        @Override
        public ClusterSession start(ClusterSpecification spec) {
            return backend().start(spec);
        }
    }
}
