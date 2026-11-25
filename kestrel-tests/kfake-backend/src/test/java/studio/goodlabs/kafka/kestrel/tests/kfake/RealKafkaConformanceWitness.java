package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.GrpcClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.contract.ResponsePatchContract.MetadataAnswer;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;

/**
 * A differential witness against real Apache Kafka (#26, first slice): the same requests, written by hand and read exactly as
 * encoded, are put to a real broker in a container and to the kfake sidecar, and what each answers is compared. It does not run a
 * scenario and it is not a verdict on any scenario's outcome: it shows, answer by answer, where the simulator and the broker agree
 * and where they are known not to.
 *
 * <p>Opt-in, like the Docker reachability witness: {@code ./gradlew :kestrel-tests:kfake-backend:realKafkaConformance} needs a Docker
 * daemon and the image {@value #IMAGE}, and fails, never skips, without them.
 */
@Tag("real-kafka")
class RealKafkaConformanceWitness {

    private static final String IMAGE = "apache/kafka:3.9.0";
    private static final String TOPIC = "conformance-topic";

    private static String container;
    private static String realAddress;
    private static SidecarProcess sidecar;
    private static ClusterSession kfake;
    /** What the real broker answered to its very first FindCoordinator, before its offsets topic existed. */
    private static int firstFindCoordinatorOfAFreshBroker;

    @BeforeAll
    static void start() throws Exception {
        int port;
        try (ServerSocket free = new ServerSocket(0)) {
            port = free.getLocalPort();
        }
        container = docker("run", "-d", "--rm", "-p", port + ":" + port,
                "-e", "KAFKA_NODE_ID=1",
                "-e", "KAFKA_PROCESS_ROLES=broker,controller",
                "-e", "KAFKA_LISTENERS=PLAINTEXT://:" + port + ",CONTROLLER://:9093",
                "-e", "KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:" + port,
                "-e", "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
                "-e", "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
                "-e", "KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT",
                "-e", "KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093",
                "-e", "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1",
                "-e", "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1",
                "-e", "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1",
                "-e", "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0",
                IMAGE).trim();
        realAddress = "localhost:" + port;
        long deadline = System.nanoTime() + Duration.ofSeconds(120).toNanos();
        while (true) {
            OptionalInt answer = OptionalInt.empty();
            try {
                answer = futureVersionApiVersions(realAddress);
            } catch (IOException notYet) {
                // the port is not open yet
            }
            if (answer.isPresent()) {
                break;
            }
            if (System.nanoTime() > deadline) {
                throw new AssertionError("the broker in " + container + " never answered an ApiVersions request");
            }
            Thread.sleep(500);
        }
        sidecar = new SidecarProcess(64);
        kfake = GrpcClusterBackend.connect(sidecar.channel()).start(
                new ClusterSpecification(1, List.of(new TopicSpec(TOPIC, 1)), KafkaTarget.of(3, 7)));
        firstFindCoordinatorOfAFreshBroker = NativePatchProbe.findCoordinatorError(realAddress, "first-group");
        // The real broker has no topic yet: the same one, made the same way a client would.
        assertThat(NativePatchProbe.createTopicError(realAddress, TOPIC)).as("the broker creates the topic").isZero();
    }

    @AfterAll
    static void stop() throws Exception {
        if (kfake != null) {
            kfake.close();
        }
        if (sidecar != null) {
            sidecar.close();
        }
        if (container != null) {
            docker("rm", "-f", container);
        }
    }

    private static String docker(String... args) throws IOException, InterruptedException {
        List<String> command = new ArrayList<>(List.of("docker"));
        command.addAll(List.of(args));
        Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
        String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        if (!process.waitFor(300, TimeUnit.SECONDS) || process.exitValue() != 0) {
            throw new AssertionError("docker " + String.join(" ", args) + " failed: " + output);
        }
        return output;
    }

    /** What one broker answers to the probes, by name, in the order asked. */
    private static Map<String, Object> observe(String address) throws InterruptedException {
        Map<String, Object> seen = new LinkedHashMap<>();
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        MetadataAnswer metadata;
        do {
            metadata = NativeProduceProbe.metadata(address, TOPIC);
            if (metadata.partitionError() == 0 && metadata.leader() >= 0) {
                break;
            }
            Thread.sleep(250);
        } while (System.nanoTime() < deadline);
        seen.put("metadata: the partition has a leader and no error", metadata.partitionError() == 0 && metadata.leader() >= 0);
        seen.put("metadata: the leader is a broker the answer lists", metadata.brokers().containsKey(metadata.leader()));
        seen.put("metadata: the controller is a broker the answer lists",
                metadata.brokers().containsKey(NativePatchProbe.controllerReportedBy(address)));
        seen.put("produce: the throttle time of an unthrottled client", NativeProduceProbe.produceThrottle(address, TOPIC, 0));
        long[] offsets = NativePatchProbe.fetchOffsets(address, TOPIC);
        seen.put("fetch: the high watermark after one record", offsets[0]);
        seen.put("fetch: the last stable offset after one record", offsets[1]);
        int coordinator = NativePatchProbe.findCoordinatorError(address, "conformance-group");
        while (coordinator != 0 && System.nanoTime() < deadline) {
            Thread.sleep(250); // a broker answers COORDINATOR_NOT_AVAILABLE until its offsets topic exists
            coordinator = NativePatchProbe.findCoordinatorError(address, "conformance-group");
        }
        seen.put("findcoordinator: the error for a group nobody used, once the coordinator can be served", coordinator);
        seen.put("createtopics: the error for a topic that exists", NativePatchProbe.createTopicError(address, TOPIC));
        seen.put("fetch: the error for a topic that does not exist", NativeProduceProbe.fetchError(address, "no-such-topic", 0));
        return seen;
    }

    @Test
    void theSimulatorAndTheBrokerAnswerTheProbesTheSame() throws Exception {
        Map<String, Object> real = observe(realAddress);
        Map<String, Object> simulated = observe(kfake.bootstrapEndpoints().addresses().get(0));
        assertThat(simulated).as("kfake and Apache Kafka %s answer these requests alike (real: %s)", IMAGE, real).isEqualTo(real);
    }

    /**
     * A known divergence, pinned so that it is noticed when it ends: a fresh Apache Kafka broker has no offsets topic, so its first
     * FindCoordinator is answered COORDINATOR_NOT_AVAILABLE (15) until the broker has created it; kfake answers 0 at once. A scenario
     * that arms its own coordinator error cannot tell the two apart; one that expects the broker's own first answer to be an error
     * cannot be run on kfake.
     */
    @Test
    void aFreshBrokerAnswersItsFirstFindCoordinator15AndKfakeAnswers0() throws Exception {
        assertThat(firstFindCoordinatorOfAFreshBroker).as("Apache Kafka, before its offsets topic exists").isEqualTo(15);
        assertThat(NativePatchProbe.findCoordinatorError(kfake.bootstrapEndpoints().addresses().get(0), "first-group"))
                .as("kfake, whose coordinator is always available: a divergence, recorded until it ends").isZero();
    }

    /**
     * A known divergence, pinned so that it is noticed when it ends: a broker answers an ApiVersions request of a version it does not
     * know with UNSUPPORTED_VERSION (35) and the versions it does, so a client can retry; kfake closes the connection instead. The
     * ceiling contract's "future-version ApiVersions" stimulus therefore cannot run against kfake (docs/development/protocol-test-traceability.md).
     */
    @Test
    void aFutureVersionOfApiVersionsIsAnswered35ByTheBrokerAndClosedByKfake() throws Exception {
        assertThat(futureVersionApiVersions(realAddress)).as("Apache Kafka answers with the error").isEqualTo(OptionalInt.of(35));
        assertThat(futureVersionApiVersions(kfake.bootstrapEndpoints().addresses().get(0)))
                .as("kfake closes the connection: a divergence, recorded until kfake answers it").isEmpty();
    }

    /** ApiVersions at version 99, which no broker supports: the error code of the answer, or empty when the connection is closed. */
    private static OptionalInt futureVersionApiVersions(String address) throws IOException {
        int colon = address.lastIndexOf(':');
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(address.substring(0, colon), Integer.parseInt(address.substring(colon + 1))), 5_000);
            socket.setSoTimeout(5_000);
            // The header of an ApiVersions version no broker knows is read as the newest one (flexible: a null client id and an empty
            // set of tagged fields), which is how a client's own first request is framed.
            ByteBuffer frame = ByteBuffer.allocate(2 + 2 + 4 + 2 + 1);
            frame.putShort((short) 18).putShort((short) 99).putInt(77).putShort((short) -1).put((byte) 0);
            OutputStream out = socket.getOutputStream();
            out.write(ByteBuffer.allocate(4).putInt(frame.capacity()).array());
            out.write(frame.array());
            out.flush();
            DataInputStream in = new DataInputStream(socket.getInputStream());
            try {
                byte[] answer = new byte[in.readInt()];
                in.readFully(answer);
                ByteBuffer buffer = ByteBuffer.wrap(answer);
                buffer.getInt(); // the correlation id
                return OptionalInt.of(buffer.getShort());
            } catch (java.io.EOFException | java.net.SocketException closed) {
                return OptionalInt.empty();
            }
        }
    }
}
