// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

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
import java.util.Properties;
import java.util.Set;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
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
import studio.goodlabs.kafka.kestrel.conformance.RealKafkaFixture;

/**
 * A differential witness against real Apache Kafka (#26, first slice): the same requests, written by hand and read exactly as
 * encoded, are put to a real broker in a container and to the kfake sidecar, and what each answers is compared; and, second slice, the
 * same scenarios of an unmodified Apache Kafka client (produce, consume, commit and resume; a committed and an aborted transaction;
 * topic administration) are run on both and what the client observed is compared. It is not a verdict on any KESTREL scenario's
 * outcome: it shows, answer by answer and scenario by scenario, where the simulator and the broker agree and where they are known not to.
 *
 * <p>Opt-in, like the Docker reachability witness: {@code ./gradlew :kestrel-tests:kfake-backend:realKafkaConformance} needs a Docker
 * daemon and the image {@link RealKafkaFixture#IMAGE} (default {@code apache/kafka:3.9.2}, set with {@code -Pkestrel.realKafka.image}),
 * and fails, never skips, without them.
 */
@Tag("real-kafka")
class RealKafkaConformanceWitness {

    private static final String IMAGE = RealKafkaFixture.IMAGE;
    private static final String TOPIC = "conformance-topic";

    private static String container;
    private static String realAddress;
    private static SidecarProcess sidecar;
    private static ClusterSession kfake;
    /** What the real broker answered to its very first FindCoordinator, before its offsets topic existed. */
    private static int firstFindCoordinatorOfAFreshBroker;
    /** The whole entry of that answer (error, node id, host, port): what a real broker reports for a key it answers with an error. */
    private static String firstFindCoordinatorEntryOfAFreshBroker;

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
        firstFindCoordinatorEntryOfAFreshBroker = NativePatchProbe.findCoordinatorEntry(realAddress, "first-group");
        firstFindCoordinatorOfAFreshBroker = Integer.parseInt(firstFindCoordinatorEntryOfAFreshBroker.split(":", -1)[0]);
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
     * What a real broker's FindCoordinator entry names when it answers with an error: no broker, node -1, no host, port -1. The
     * {@code set-coordinator-error} patch reports the same, so a client and a test read an errored entry as they would from Kafka.
     */
    @Test
    void aRealBrokersErroredFindCoordinatorEntryNamesNoBroker() {
        assertThat(firstFindCoordinatorEntryOfAFreshBroker).as("Apache Kafka %s: error, node, host, port of the entry that carried an error", IMAGE)
                .isEqualTo("15:-1::-1");
    }

    /**
     * A known divergence, pinned so that it is noticed when it ends: a broker answers an ApiVersions request of a version it does not
     * know with UNSUPPORTED_VERSION (35) and the versions it does, so a client can retry; kfake closes the connection instead. The
     * ceiling contract's "future-version ApiVersions" stimulus therefore cannot run against kfake.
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

    // ------------------------------------------------------------------------------------------------------
    // scenarios (#26, second slice): the same scenario of an unmodified Apache Kafka client, on the broker and on kfake, and what the
    // client observed, compared. A scenario's outcome here is what its client saw, never a verdict of KESTREL's.

    private static Properties clientProps(String address) {
        Properties props = new Properties();
        props.put("bootstrap.servers", address);
        return props;
    }

    private static KafkaProducer<String, String> producer(String address, String transactionalId) {
        Properties props = clientProps(address);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "30000");
        if (transactionalId != null) {
            props.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, transactionalId);
        }
        return new KafkaProducer<>(props);
    }

    private static KafkaConsumer<String, String> consumer(String address, String group, String isolation) {
        Properties props = clientProps(address);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, isolation);
        if (group != null) {
            props.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        }
        return new KafkaConsumer<>(props);
    }

    /**
     * The topic, made the way each side is made to have one: by the Java AdminClient on the broker, and by the session on kfake. The
     * AdminClient cannot create a topic on kfake (see {@link #theJavaAdminClientCannotCreateATopicOnKfake}), so the scenarios do not ask it to.
     */
    private static void createTopic(String address, String topic, int partitions) throws Exception {
        if (address.equals(realAddress)) {
            try (Admin admin = Admin.create(clientProps(address))) {
                admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1))).all().get(60, TimeUnit.SECONDS);
            }
        } else {
            kfake.mutations().execute(new studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.CreateTopic(
                    new TopicSpec(topic, partitions)));
        }
    }

    /** Everything a consumer reads until it has seen {@code want} records or the time is up, as key=value in the order read. */
    private static List<String> read(KafkaConsumer<String, String> consumer, int want, Duration within) {
        List<String> seen = new ArrayList<>();
        long deadline = System.nanoTime() + within.toNanos();
        while (seen.size() < want && System.nanoTime() < deadline) {
            for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofMillis(500))) {
                seen.add(r.offset() + ":" + r.key() + "=" + r.value());
            }
        }
        return seen;
    }

    /** Produce, consume, commit and resume: what the client saw of one consumer group's life on one topic. */
    private static Map<String, Object> produceConsumeCommitResume(String address) throws Exception {
        String topic = "scenario-a";
        createTopic(address, topic, 1);
        Map<String, Object> seen = new LinkedHashMap<>();
        List<Long> offsets = new ArrayList<>();
        try (KafkaProducer<String, String> producer = producer(address, null)) {
            for (int i = 0; i < 10; i++) {
                offsets.add(producer.send(new ProducerRecord<>(topic, "k" + i, "v" + i)).get(30, TimeUnit.SECONDS).offset());
            }
        }
        seen.put("the offsets the producer was acknowledged with", offsets);
        try (KafkaConsumer<String, String> first = consumer(address, "group-a", "read_uncommitted")) {
            first.subscribe(List.of(topic));
            seen.put("the records the first consumer read, in order", read(first, 10, Duration.ofSeconds(60)));
            first.commitSync();
            seen.put("the offset the group committed", first.committed(Set.of(new TopicPartition(topic, 0)))
                    .get(new TopicPartition(topic, 0)).offset());
        }
        try (KafkaProducer<String, String> producer = producer(address, null)) {
            producer.send(new ProducerRecord<>(topic, "k10", "v10")).get(30, TimeUnit.SECONDS);
            producer.send(new ProducerRecord<>(topic, "k11", "v11")).get(30, TimeUnit.SECONDS);
        }
        try (KafkaConsumer<String, String> second = consumer(address, "group-a", "read_uncommitted")) {
            second.subscribe(List.of(topic));
            seen.put("the records the same group read after it resumed", read(second, 2, Duration.ofSeconds(60)));
        }
        return seen;
    }

    /** A transaction that commits and one that aborts: what a read-committed and a read-uncommitted consumer saw. */
    private static Map<String, Object> transactionVisibility(String address) throws Exception {
        String topic = "scenario-b";
        createTopic(address, topic, 1);
        Map<String, Object> seen = new LinkedHashMap<>();
        try (KafkaProducer<String, String> producer = producer(address, "scenario-b-txn")) {
            producer.initTransactions();
            producer.beginTransaction();
            for (int i = 0; i < 3; i++) {
                producer.send(new ProducerRecord<>(topic, "c" + i, "committed-" + i)).get(30, TimeUnit.SECONDS);
            }
            producer.commitTransaction();
            producer.beginTransaction();
            for (int i = 0; i < 2; i++) {
                producer.send(new ProducerRecord<>(topic, "a" + i, "aborted-" + i)).get(30, TimeUnit.SECONDS);
            }
            producer.abortTransaction();
        }
        try (KafkaConsumer<String, String> committed = consumer(address, null, "read_committed")) {
            committed.assign(List.of(new TopicPartition(topic, 0)));
            seen.put("what a read-committed consumer read", read(committed, 3, Duration.ofSeconds(60)));
            seen.put("and nothing more of it", read(committed, 1, Duration.ofSeconds(3)));
        }
        try (KafkaConsumer<String, String> uncommitted = consumer(address, null, "read_uncommitted")) {
            uncommitted.assign(List.of(new TopicPartition(topic, 0)));
            seen.put("how many records a read-uncommitted consumer read", read(uncommitted, 5, Duration.ofSeconds(60)).size());
        }
        return seen;
    }

    /** Topic administration: what an admin client saw of creating a topic twice, describing it and deleting it. */
    private static Map<String, Object> topicAdministration(String address) throws Exception {
        String topic = "scenario-c";
        Map<String, Object> seen = new LinkedHashMap<>();
        createTopic(address, topic, 2);
        try (Admin admin = Admin.create(clientProps(address))) {
            int partitions = -1;
            long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
            while (partitions < 0 && System.nanoTime() < deadline) {
                try { // a broker's metadata catches up with a topic it just created
                    partitions = admin.describeTopics(List.of(topic)).allTopicNames().get(60, TimeUnit.SECONDS).get(topic).partitions().size();
                } catch (java.util.concurrent.ExecutionException notYet) {
                    Thread.sleep(250);
                }
            }
            seen.put("the partitions of the topic", partitions);
            admin.deleteTopics(List.of(topic)).all().get(60, TimeUnit.SECONDS);
            try {
                admin.describeTopics(List.of(topic)).allTopicNames().get(60, TimeUnit.SECONDS);
                seen.put("describing the topic after it was deleted", "described");
            } catch (java.util.concurrent.ExecutionException e) {
                seen.put("describing the topic after it was deleted", e.getCause().getClass().getSimpleName());
            }
        }
        return seen;
    }

    /**
     * A known divergence, pinned so that it is noticed when it ends: the Apache Kafka AdminClient reads the topic configurations of a
     * CreateTopics answer from version 5 and fails with a NullPointerException on kfake's, which carries none. The broker answers them.
     * A scenario whose client creates its topics with the Java AdminClient cannot run on kfake; one that opens its cluster with the
     * topics it needs, or whose client is franz-go, can.
     */
    @Test
    void theJavaAdminClientCannotCreateATopicOnKfake() throws Exception {
        try (Admin admin = Admin.create(clientProps(realAddress))) {
            admin.createTopics(List.of(new NewTopic("divergence-real", 1, (short) 1))).all().get(60, TimeUnit.SECONDS);
        }
        try (Admin admin = Admin.create(clientProps(kfake.bootstrapEndpoints().addresses().get(0)))) {
            assertThat(org.assertj.core.api.Assertions.catchThrowable(
                    () -> admin.createTopics(List.of(new NewTopic("divergence-kfake", 1, (short) 1))).all().get(60, TimeUnit.SECONDS)))
                    .as("kfake: a divergence, recorded until its CreateTopics answer carries the configurations")
                    .hasRootCauseInstanceOf(NullPointerException.class);
        }
    }

    @Test
    void aProduceConsumeCommitAndResumeScenarioHasTheSameOutcomeOnTheBrokerAndOnKfake() throws Exception {
        Map<String, Object> real = produceConsumeCommitResume(realAddress);
        Map<String, Object> simulated = produceConsumeCommitResume(kfake.bootstrapEndpoints().addresses().get(0));
        assertThat(simulated).as("what the client saw on kfake and on Apache Kafka %s (real: %s)", IMAGE, real).isEqualTo(real);
    }

    @Test
    void aTransactionThatCommitsAndOneThatAbortsAreSeenTheSameOnTheBrokerAndOnKfake() throws Exception {
        Map<String, Object> real = transactionVisibility(realAddress);
        Map<String, Object> simulated = transactionVisibility(kfake.bootstrapEndpoints().addresses().get(0));
        assertThat(simulated).as("what the consumers saw on kfake and on Apache Kafka %s (real: %s)", IMAGE, real).isEqualTo(real);
    }

    @Test
    void creatingDescribingAndDeletingATopicHasTheSameOutcomeOnTheBrokerAndOnKfake() throws Exception {
        Map<String, Object> real = topicAdministration(realAddress);
        Map<String, Object> simulated = topicAdministration(kfake.bootstrapEndpoints().addresses().get(0));
        assertThat(simulated).as("what the admin client saw on kfake and on Apache Kafka %s (real: %s)", IMAGE, real).isEqualTo(real);
    }
}
