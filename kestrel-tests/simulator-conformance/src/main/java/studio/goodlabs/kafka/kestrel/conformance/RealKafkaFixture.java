// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.conformance;

import java.time.Duration;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.FeatureMetadata;
import org.testcontainers.DockerClientFactory;
import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import java.io.IOException;
import java.net.ServerSocket;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

/**
 * The real-Kafka reference (#26, ADR-0009): one pinned Apache Kafka broker in KRaft mode in a container. It is a
 * fixture an independent workload runs against, not a KESTREL backend: nothing here controls the cluster, and it is
 * never its own oracle.
 *
 * <p>Starting it needs a Docker daemon and fails, never skips, without one. The bootstrap address is the one the host
 * can reach; it is not assumed reachable from a workload in another network (a Kubernetes pod, another container).
 */
public final class RealKafkaFixture implements AutoCloseable {

    /**
     * The broker image every real-Kafka test runs: {@code apache/kafka:3.9.2}, or the one {@code -Pkestrel.realKafka.image} gives
     * the realKafkaConformance task (passed on as the system property {@code kestrel.realKafka.image}). Another release is
     * another set of conformance cells, each "not run" until run; choosing an image does not record any of them.
     */
    public static final String IMAGE = System.getProperty("kestrel.realKafka.image", "apache/kafka:3.9.2");

    /** The release under test, read from the image tag ({@code major.minor.patch}); an image without one is refused. */
    public static final String RELEASE = release(IMAGE);

    public static final int MAJOR = Integer.parseInt(RELEASE.split("\\.")[0]);

    public static final int MINOR = Integer.parseInt(RELEASE.split("\\.")[1]);

    /**
     * The Produce versions a broker of {@link #RELEASE} states in its ApiVersions answer, {@code {lowest, highest}}, as observed
     * from the running broker, not as its client library parses them: Apache Kafka 4.4.0 still states Produce from version 0 (a
     * 4.x kafka-clients parses only 3 and later, KIP-896), and states 13 (topic ids, from 4.1). A release not listed is refused
     * rather than guessed: add its range when it is first run.
     */
    public static short[] brokerProduceVersions() {
        if (MAJOR == 3 && MINOR == 9) {
            return new short[] {0, 11};
        }
        if (MAJOR == 4 && MINOR == 0) {
            return new short[] {0, 12};
        }
        if (MAJOR == 4 && MINOR >= 1 && MINOR <= 4) {
            return new short[] {0, 13};
        }
        throw new IllegalStateException("the Produce versions of Apache Kafka " + RELEASE + " are not recorded; add them before running it");
    }

    private static String release(String image) {
        java.util.regex.Matcher tag = java.util.regex.Pattern.compile(":(\\d+\\.\\d+\\.\\d+)$").matcher(image);
        if (!tag.find()) {
            throw new IllegalArgumentException("kestrel.realKafka.image needs a major.minor.patch tag, not " + image);
        }
        return tag.group(1);
    }

    /** The options of a managed real-Kafka backend that runs {@link #IMAGE}, with {@code extra} options. */
    public static Map<String, String> managedOptions(Map<String, String> extra) {
        Map<String, String> options = new TreeMap<>(extra);
        options.put("provisioner", "managed");
        options.put("kafka-image", IMAGE);
        return Map.copyOf(options);
    }

    private final GenericContainer<?> container;
    private final int hostPort;

    private RealKafkaFixture(GenericContainer<?> container, int hostPort) {
        this.container = container;
        this.hostPort = hostPort;
    }

    /** Starts the broker. @throws IllegalStateException when Docker is not available: a conformance run never skips. */
    public static RealKafkaFixture start() {
        if (!DockerClientFactory.instance().isDockerAvailable()) {
            throw new IllegalStateException(
                    "a real-Kafka conformance run needs a Docker daemon and none is available; it does not skip");
        }
        // The broker advertises the address the host reaches it on, which has to be known before it starts, so the host
        // port is chosen first and bound to the broker's listener.
        int hostPort = freePort();
        GenericContainer<?> container = new GenericContainer<>(DockerImageName.parse(IMAGE))
                .withEnv("KAFKA_NODE_ID", "1")
                .withEnv("KAFKA_PROCESS_ROLES", "broker,controller")
                .withEnv("KAFKA_LISTENERS", "PLAINTEXT://:9092,BROKER://:9094,CONTROLLER://:9093")
                .withEnv("KAFKA_ADVERTISED_LISTENERS", "PLAINTEXT://127.0.0.1:" + hostPort + ",BROKER://localhost:9094")
                .withEnv("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER")
                .withEnv("KAFKA_LISTENER_SECURITY_PROTOCOL_MAP", "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,BROKER:PLAINTEXT")
                // The broker talks to itself (transaction verification, the coordinator) on a listener of its own: the address
                // it advertises to clients is a port of the host, which the container cannot reach.
                .withEnv("KAFKA_INTER_BROKER_LISTENER_NAME", "BROKER")
                .withEnv("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:9093")
                .withEnv("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
                .withEnv("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
                .withEnv("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
                .withEnv("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
                .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig()
                        .withPortBindings(new PortBinding(Ports.Binding.bindPort(hostPort), new ExposedPort(9092))))
                .waitingFor(Wait.forLogMessage(".*Kafka Server started.*", 1))
                .withStartupTimeout(Duration.ofMinutes(3));
        try {
            container.start();
        } catch (RuntimeException e) {
            container.stop();
            throw e;
        }
        return new RealKafkaFixture(container, hostPort);
    }

    private static int freePort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new IllegalStateException("no free port for the reference broker", e);
        }
    }

    /** The address a client on this host connects to. */
    public String bootstrapServers() {
        return "127.0.0.1:" + hostPort;
    }

    public String release() {
        return RELEASE;
    }

    /**
     * The profile the broker actually has, as its own feature metadata reports it, so a record names more than the
     * label of the image.
     */
    public String effectiveProfile() {
        Properties config = new Properties();
        config.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers());
        config.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 30_000);
        try (Admin admin = Admin.create(config)) {
            FeatureMetadata features = admin.describeFeatures().featureMetadata().get(30, TimeUnit.SECONDS);
            Map<String, String> finalized = new TreeMap<>();
            features.finalizedFeatures().forEach((name, range) ->
                    finalized.put(name, range.minVersionLevel() + ".." + range.maxVersionLevel()));
            return "kraft; image=" + IMAGE + "; finalized-features=" + finalized;
        } catch (Exception e) {
            throw new IllegalStateException("could not read the broker's effective profile", e);
        }
    }

    @Override
    public void close() {
        container.stop();
    }
}
