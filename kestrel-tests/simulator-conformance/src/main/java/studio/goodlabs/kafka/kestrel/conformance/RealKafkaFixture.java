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

    /** The release under test. A new release is a new constant and new cells, each "not run" until run. */
    public static final String RELEASE = "3.9.2";

    public static final String IMAGE = "apache/kafka:" + RELEASE;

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
