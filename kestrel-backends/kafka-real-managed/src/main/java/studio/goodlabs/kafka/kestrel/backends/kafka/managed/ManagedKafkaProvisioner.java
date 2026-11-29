// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.kafka.managed;

import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.FeatureMetadata;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;
import studio.goodlabs.kafka.kestrel.backends.kafka.KafkaClusterProvisioner;
import studio.goodlabs.kafka.kestrel.backends.kafka.ProvisionedCluster;

/**
 * One pinned Apache Kafka broker in KRaft mode, in a container (ADR-0021). It has four named listeners:
 *
 * <ul>
 *   <li>{@code CLIENT}: advertises the interposer's address, so a workload that bootstrapped through the interposer
 *       stays on it after metadata discovery. The interposer forwards to the host port this binds.
 *   <li>{@code WITNESS}: advertises its own published host port, never an interposer port. Every independent witness,
 *       and the backend's own administrative connections, use it, so none of their requests can be matched by a rule,
 *       delayed or attributed to the workload, however the cluster's metadata changes.
 *   <li>{@code BROKER}: the broker's own traffic with itself (transaction verification, the coordinator), on an
 *       address the container reaches.
 *   <li>{@code CONTROLLER}: the KRaft quorum.
 * </ul>
 *
 * <p>Starting it needs a Docker daemon and fails, never skips, without one.
 */
public final class ManagedKafkaProvisioner implements KafkaClusterProvisioner {

    /** The release under test. A new release is a new image and new cells, each "not run" until run. */
    public static final String DEFAULT_IMAGE = "apache/kafka:3.9.0";

    private static final int START_ATTEMPTS = 3;

    private static final Pattern RELEASE = Pattern.compile(":(\\d+\\.\\d+\\.\\d+)$");

    @Override
    public String name() {
        return "managed";
    }

    @Override
    public Set<String> options() {
        return Set.of("kafka-image");
    }

    @Override
    public java.util.Optional<Presentation> presentation(Map<String, String> options) {
        String release = release(options.getOrDefault("kafka-image", DEFAULT_IMAGE));
        return release.equals("unknown") ? java.util.Optional.empty() : java.util.Optional.of(new Presentation(1, release));
    }

    @Override
    public ProvisionedCluster provision(ProvisioningRequest request) {
        if (!DockerClientFactory.instance().isDockerAvailable()) {
            throw new IllegalStateException(
                    "a managed real-Kafka cluster needs a Docker daemon and none is available; it does not fall back");
        }
        String image = request.options().getOrDefault("kafka-image", DEFAULT_IMAGE);
        // The two host ports are chosen before the broker exists, because it advertises one of them; another process may take
        // either between the choice and the bind. That is a failure to bind, not a failure of Kafka, so it is tried again with
        // fresh ports, a bounded number of times, and any other failure is reported at once.
        Started started = startingWithRetry(START_ATTEMPTS, () -> {
            int clientPort = freePort();
            int witnessPort = freePort();
            return new Started(container(image, request, clientPort, witnessPort), clientPort, witnessPort);
        }, attempt -> attempt.container().start(), attempt -> attempt.container().stop());
        return provisioned(started.container(), image, started.clientPort(), started.witnessPort());
    }

    /** One attempt to start a broker: its container and the two host ports it was given. */
    private record Started(GenericContainer<?> container, int clientPort, int witnessPort) {}

    /**
     * Starts what {@code create} makes, trying again with a fresh one only when the start failed to bind a port and what it
     * began was released. A failure that is anything else is thrown at once; so is a bind failure whose release also failed, with
     * that failure attached, because trying again would leave the half-started one behind while another is started.
     */
    static <A> A startingWithRetry(int attempts, java.util.function.Supplier<A> create, java.util.function.Consumer<A> start,
            java.util.function.Consumer<A> release) {
        RuntimeException lastBindFailure = null;
        for (int attempt = 1; attempt <= attempts; attempt++) {
            A candidate = create.get();
            java.util.concurrent.atomic.AtomicBoolean released = new java.util.concurrent.atomic.AtomicBoolean(true);
            try {
                startReleasingOnFailure(() -> start.accept(candidate), () -> {
                    released.set(false);
                    release.accept(candidate);
                    released.set(true);
                });
            } catch (RuntimeException e) {
                if (!released.get() || !isPortBindFailure(e)) {
                    throw e;
                }
                lastBindFailure = e;
                continue;
            }
            return candidate;
        }
        throw new IllegalStateException("the managed broker could not bind its host ports in " + attempts + " attempts", lastBindFailure);
    }

    private static boolean isPortBindFailure(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            String message = String.valueOf(cause.getMessage()).toLowerCase(java.util.Locale.ROOT);
            if (message.contains("ports are not available") || message.contains("address already in use")
                    || message.contains("programming external connectivity") || message.contains("port is already allocated")) {
                return true;
            }
        }
        return false;
    }

    private static GenericContainer<?> container(String image, ProvisioningRequest request, int clientPort, int witnessPort) {
        return new GenericContainer<>(DockerImageName.parse(image))
                .withEnv("KAFKA_NODE_ID", "1")
                .withEnv("KAFKA_PROCESS_ROLES", "broker,controller")
                .withEnv("KAFKA_LISTENERS", "CLIENT://:9092,WITNESS://:9095,BROKER://:9094,CONTROLLER://:9093")
                .withEnv("KAFKA_ADVERTISED_LISTENERS",
                        "CLIENT://" + request.advertisedClientHost() + ":" + request.advertisedClientPort()
                                + ",WITNESS://127.0.0.1:" + witnessPort + ",BROKER://localhost:9094")
                .withEnv("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER")
                .withEnv("KAFKA_LISTENER_SECURITY_PROTOCOL_MAP",
                        "CONTROLLER:PLAINTEXT,CLIENT:PLAINTEXT,WITNESS:PLAINTEXT,BROKER:PLAINTEXT")
                .withEnv("KAFKA_INTER_BROKER_LISTENER_NAME", "BROKER")
                .withEnv("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:9093")
                .withEnv("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
                .withEnv("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
                .withEnv("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
                .withEnv("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
                .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig().withPortBindings(
                        new PortBinding(Ports.Binding.bindPort(clientPort), new ExposedPort(9092)),
                        new PortBinding(Ports.Binding.bindPort(witnessPort), new ExposedPort(9095))))
                .waitingFor(Wait.forLogMessage(".*Kafka Server started.*", 1))
                .withStartupTimeout(Duration.ofMinutes(3));
    }

    private ProvisionedCluster provisioned(GenericContainer<?> container, String image, int clientPort, int witnessPort) {
        String witness = "127.0.0.1:" + witnessPort;
        String release = release(image);
        String profile = releasingOnFailure(() -> profile(image, witness), container::stop);
        return new ProvisionedCluster() {
            @Override
            public InetSocketAddress clientListener() {
                return new InetSocketAddress("127.0.0.1", clientPort);
            }

            @Override
            public String witnessBootstrap() {
                return witness;
            }

            @Override
            public int brokerId() {
                return 1;
            }

            @Override
            public String kafkaRelease() {
                return release;
            }

            @Override
            public String effectiveProfile() {
                return profile;
            }

            @Override
            public void close() {
                container.stop();
            }
        };
    }

    /**
     * Starts what is being provisioned and releases it when the start fails. The failure that stopped the start is the one thrown:
     * a release that fails as well is attached to it as suppressed and never put in its place.
     */
    static void startReleasingOnFailure(Runnable start, Runnable release) {
        releasingOnFailure(() -> {
            start.run();
            return null;
        }, release);
    }

    /** The result of {@code action}, or, when it fails, its failure after {@code release} was attempted (a failed release is suppressed). */
    static <T> T releasingOnFailure(java.util.function.Supplier<T> action, Runnable release) {
        try {
            return action.get();
        } catch (RuntimeException failure) {
            try {
                release.run();
            } catch (RuntimeException releaseFailure) {
                failure.addSuppressed(releaseFailure);
            }
            throw failure;
        }
    }

    static String release(String image) {
        Matcher matcher = RELEASE.matcher(image);
        return matcher.find() ? matcher.group(1) : "unknown";
    }

    /** The profile the broker has, as its own feature metadata reports it, so a record names more than an image label. */
    private static String profile(String image, String witnessBootstrap) {
        Properties config = new Properties();
        config.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, witnessBootstrap);
        config.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 30_000);
        try (Admin admin = Admin.create(config)) {
            FeatureMetadata features = admin.describeFeatures().featureMetadata().get(30, TimeUnit.SECONDS);
            Map<String, String> finalized = new TreeMap<>();
            features.finalizedFeatures().forEach((name, range) ->
                    finalized.put(name, range.minVersionLevel() + ".." + range.maxVersionLevel()));
            return "kraft; image=" + image + "; finalized-features=" + finalized;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while reading the broker's effective profile", e);
        } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException e) {
            throw new IllegalStateException("could not read the broker's effective profile through the witness listener", e);
        }
    }

    private static int freePort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new IllegalStateException("no free port for the managed broker", e);
        }
    }
}
