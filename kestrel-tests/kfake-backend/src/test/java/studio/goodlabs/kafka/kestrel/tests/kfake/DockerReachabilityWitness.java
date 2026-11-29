// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.GrpcClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.domain.cluster.BrokerEndpoints;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;

/**
 * The Docker-network reachability witness of #55 / ADR-0011: an unmodified Apache Kafka client and an
 * unmodified franz-go client, each in a container on a Docker network of its own, discover every broker
 * through Metadata and use the addresses the brokers advertise; and the loopback-only control plane is not
 * reachable from that network whatever the data plane binds.
 *
 * <p>Given a cluster whose brokers bind every interface and advertise the address of this host that a
 * container can reach (Kestrel never probes Docker, so the harness names it: the first private IPv4 address
 * of this host), when a client inside a container network is started with only the advertised bootstrap
 * address, then it finds all three brokers there and a record produced to each partition is read back.
 * Reachability is decided on the host's own address rather than {@code host.docker.internal}, because on
 * Docker Desktop that name reaches a listener bound to the loopback and would hide exactly the control-plane
 * regression the last test is for.
 *
 * <p>Opt-in: it needs a Docker daemon, so it is excluded from {@code test} (and so from {@code build}) and
 * run by {@code ./gradlew :kestrel-tests:kfake-backend:dockerWitness}. When it is asked for and Docker is
 * not available it <strong>fails</strong>; it never skips. The container half of each client is built by
 * that task (the franz-go test binary of {@code adapter/cluster} for Linux, and the Java probe with the
 * kafka-clients jars).
 */
@Tag("docker")
class DockerReachabilityWitness {

    private static final String TOPIC = "witness-topic";
    private static final int BROKERS = 3;
    private static final int PARTITIONS = 3;

    private static SidecarProcess sidecar;
    private static String network;
    private static String hostAddress;
    private static Path goProbe;
    private static Path javaLibs;
    private static Path javaProbeSource;

    @BeforeAll
    static void startTheWorld() throws Exception {
        requireDocker();
        goProbe = requiredPath("kestrel.docker.probe.go");
        javaLibs = requiredPath("kestrel.docker.probe.libs");
        javaProbeSource = requiredPath("kestrel.docker.probe.source");
        hostAddress = containerReachableHostAddress();
        network = "kestrel-witness-" + UUID.randomUUID().toString().substring(0, 8);
        Exec created = run(30, "docker", "network", "create", network);
        assertThat(created.exit).as("docker network create: %s", created.output).isZero();
        sidecar = new SidecarProcess(64);
    }

    @AfterAll
    static void tearDown() throws Exception {
        if (sidecar != null) {
            sidecar.close();
        }
        if (network != null) {
            run(30, "docker", "network", "rm", network);
        }
    }

    private ClusterSession startCluster() {
        ClusterSpecification spec = new ClusterSpecification(
                BROKERS, List.of(new TopicSpec(TOPIC, PARTITIONS)), KafkaTarget.of(3, 7),
                BrokerEndpoints.advertising("0.0.0.0", hostAddress));
        return GrpcClusterBackend.connect(sidecar.channel()).start(spec);
    }

    @Test
    void anUnmodifiedApacheKafkaClientInAContainerNetworkReachesTheAdvertisedBrokers() {
        try (ClusterSession session = startCluster()) {
            String bootstrap = String.join(",", session.bootstrapEndpoints().addresses());
            assertThat(bootstrap).as("advertised at the host address, not the bind host").startsWith(hostAddress + ":");

            Exec probe = run(180, "docker", "run", "--rm", "--network", network,
                    "-v", javaLibs.toAbsolutePath() + ":/libs:ro",
                    "-v", javaProbeSource.toAbsolutePath() + ":/probe/DockerProbe.java:ro",
                    "eclipse-temurin:17-jdk",
                    "java", "-cp", "/libs/*", "/probe/DockerProbe.java", bootstrap, hostAddress, TOPIC,
                    Integer.toString(PARTITIONS));

            assertThat(probe.exit).as("the Kafka client in the container: %s", probe.output).isZero();
            assertThat(probe.output).contains("PROBE-OK client=apache-kafka-java brokers=" + BROKERS)
                    .contains("produced=" + PARTITIONS + " consumed=" + PARTITIONS);
        }
    }

    @Test
    void anUnmodifiedFranzGoClientInAContainerNetworkReachesTheAdvertisedBrokers() {
        try (ClusterSession session = startCluster()) {
            String bootstrap = String.join(",", session.bootstrapEndpoints().addresses());

            Exec probe = run(180, "docker", "run", "--rm", "--network", network,
                    "-v", goProbe.toAbsolutePath() + ":/probe/cluster.test:ro",
                    "-e", "KESTREL_DOCKER_PROBE_BOOTSTRAP=" + bootstrap,
                    "-e", "KESTREL_DOCKER_PROBE_ADVERTISED_HOST=" + hostAddress,
                    "-e", "KESTREL_DOCKER_PROBE_TOPIC=" + TOPIC,
                    "-e", "KESTREL_DOCKER_PROBE_PARTITIONS=" + PARTITIONS,
                    "alpine:3.20",
                    "/probe/cluster.test", "-test.run", "^TestFranzGoReachesTheAdvertisedBrokersFromInsideAContainerNetwork$",
                    "-test.v");

            assertThat(probe.exit).as("the franz-go client in the container: %s", probe.output).isZero();
            assertThat(probe.output).as("the probe ran, and was not skipped")
                    .contains("PROBE-OK client=franz-go brokers=" + BROKERS)
                    .contains("produced=" + PARTITIONS + " consumed=" + PARTITIONS)
                    .doesNotContain("SKIP");
        }
    }

    @Test
    void theControlPlaneStaysLoopbackOnlyWhileTheDataPlaneIsReachableFromTheContainerNetwork() {
        assertThat(sidecar.address()).as("the sidecar's control plane is a loopback address").startsWith("127.0.0.1:");
        int controlPort = Integer.parseInt(sidecar.address().substring(sidecar.address().lastIndexOf(':') + 1));

        try (ClusterSession session = startCluster()) {
            int dataPort = Integer.parseInt(session.bootstrapEndpoints().addresses().get(0)
                    .substring(session.bootstrapEndpoints().addresses().get(0).lastIndexOf(':') + 1));

            Exec data = tcpConnect(hostAddress, dataPort);
            assertThat(data.exit)
                    .as("a broker bound to every interface is reachable from the container network, so a refusal below "
                            + "means the listener, not the network: %s", data.output)
                    .isZero();
            Exec control = tcpConnect(hostAddress, controlPort);
            assertThat(control.exit)
                    .as("the control plane must not accept a connection from the container network at %s:%d: %s",
                            hostAddress, controlPort, control.output)
                    .isNotZero();
        }
    }

    private static Exec tcpConnect(String host, int port) {
        return run(60, "docker", "run", "--rm", "--network", network, "alpine:3.20",
                "nc", "-z", "-w", "5", host, Integer.toString(port));
    }

    // ---- environment ------------------------------------------------------------------------------------

    private static void requireDocker() {
        Exec docker;
        try {
            docker = run(30, "docker", "version", "--format", "{{.Server.Version}}");
        } catch (RuntimeException e) {
            throw new AssertionError("the Docker witness was asked for and the docker CLI cannot be run: " + e.getMessage(), e);
        }
        if (docker.exit != 0 || docker.output.isBlank()) {
            throw new AssertionError(
                    "the Docker witness was asked for and no Docker daemon answers (it never skips): " + docker.output);
        }
    }

    private static Path requiredPath(String property) {
        String value = System.getProperty(property);
        if (value == null || !Files.exists(Path.of(value))) {
            throw new AssertionError(property + " is not set to an existing path (" + value
                    + "): run this through :kestrel-tests:kfake-backend:dockerWitness, which builds the container probes");
        }
        return Path.of(value);
    }

    /** The first private IPv4 address of this host, which is what a container on a bridge network reaches. */
    private static String containerReachableHostAddress() throws IOException {
        List<NetworkInterface> interfaces = Collections.list(NetworkInterface.getNetworkInterfaces());
        for (NetworkInterface candidate : interfaces) {
            if (!candidate.isUp() || candidate.isLoopback()) {
                continue;
            }
            for (InetAddress address : Collections.list(candidate.getInetAddresses())) {
                if (address instanceof Inet4Address && address.isSiteLocalAddress()) {
                    return address.getHostAddress();
                }
            }
        }
        throw new AssertionError("this host has no private IPv4 address a container could reach");
    }

    private record Exec(int exit, String output) {}

    private static Exec run(int timeoutSeconds, String... command) {
        List<String> args = new ArrayList<>(List.of(command));
        try {
            Process process = new ProcessBuilder(args).redirectErrorStream(true).start();
            byte[][] captured = new byte[1][];
            Thread reader = new Thread(() -> {
                try {
                    captured[0] = process.getInputStream().readAllBytes();
                } catch (IOException e) {
                    captured[0] = ("unreadable: " + e).getBytes(StandardCharsets.UTF_8);
                }
            });
            reader.start();
            if (!process.waitFor(timeoutSeconds, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                reader.join(5_000);
                throw new AssertionError("timed out after " + timeoutSeconds + "s: " + String.join(" ", args));
            }
            reader.join(10_000);
            String output = captured[0] == null ? "" : new String(captured[0], StandardCharsets.UTF_8).strip();
            return new Exec(process.exitValue(), output);
        } catch (IOException e) {
            throw new IllegalStateException("could not run " + String.join(" ", args), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
