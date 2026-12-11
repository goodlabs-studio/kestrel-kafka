// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.kafka;

import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.TopicPartitionInfo;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityResolution;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClusterCompatibility;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityProfile;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaRelease;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSessionId;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;

/**
 * The backend: provisions a real cluster, puts an interposer in front of its client listener and gives the session
 * the ports of the application over both. Holds no per-test state; every session owns its own cluster, interposer
 * and event log.
 */
final class RealKafkaBackend implements ClusterBackend {

    private static final AtomicLong SESSIONS = new AtomicLong();

    private final KafkaClusterProvisioner provisioner;
    private final Map<String, String> options;
    private final String listenHost;
    private final int port;
    private final String advertisedHost;
    private final int startupSeconds;
    private final int eventRetention;

    RealKafkaBackend(
            KafkaClusterProvisioner provisioner,
            Map<String, String> options,
            String listenHost,
            int port,
            String advertisedHost,
            int startupSeconds,
            int eventRetention) {
        this.provisioner = provisioner;
        this.options = Map.copyOf(options);
        this.listenHost = listenHost;
        this.port = port;
        this.advertisedHost = advertisedHost;
        this.startupSeconds = startupSeconds;
        this.eventRetention = eventRetention;
    }

    @Override
    public BackendCapabilities capabilities() {
        return RealKafkaCapabilities.ADVERTISED;
    }

    /**
     * The Kafka release the provisioner states for the cluster it starts (a managed image's release tag, or the release an external
     * cluster was declared to be), and unknown (empty) when it states none: the broker's version is never guessed.
     */
    @Override
    public java.util.Optional<String> implementationVersion() {
        return provisioner.presentation(options).map(presentation -> presentation.kafkaRelease());
    }

    @Override
    public PreflightResult preflight(ClusterSpecification spec, Set<CapabilityRequirement> required) {
        Set<CapabilityRequirement> all = new LinkedHashSet<>(required);
        all.addAll(spec.derivedRequirements());
        Set<CapabilityId> missing = RealKafkaCapabilities.ADVERTISED.missing(all);
        if (!missing.isEmpty()) {
            return new PreflightResult.Unsupported(missing, "the kafka backend does not advertise " + missing);
        }
        if (spec.brokers() != 1) {
            return new PreflightResult.Unsupported(Set.of(),
                    "the kafka backend fronts one broker; " + spec.brokers() + " were asked for (multi-broker is not advertised)");
        }
        return new PreflightResult.Supported();
    }

    /**
     * The compatibility this backend can present before it starts anything (ADR-0007): the release the provisioner states and
     * nothing else. The API versions and features of the broker are not known until it runs, so they are not promised; a
     * requirement on them is indeterminate and the scenario is refused, never run on a guess. A release that is not known, or
     * more than one broker, is not presented at all.
     */
    @Override
    public CompatibilityResolution resolveCompatibility(ClusterSpecification spec, Set<CompatibilityRequirement> brokerRequirements) {
        if (spec.brokers() != 1) {
            return new CompatibilityResolution.Unsupported(
                    "the kafka backend fronts one broker; " + spec.brokers() + " were asked for");
        }
        var presentation = provisioner.presentation(options);
        if (presentation.isEmpty()) {
            return new CompatibilityResolution.Unsupported("the Kafka release of the cluster is not known without starting it: "
                    + "set 'kafka-release' (external) or use an image with a release tag (managed)");
        }
        return new CompatibilityResolution.Presents(new ClusterCompatibility(Map.of(
                new BrokerId(presentation.get().brokerId()), CompatibilityProfile.ofRelease(release(presentation.get().kafkaRelease())))));
    }

    static KafkaRelease release(String majorMinorPatch) {
        String[] parts = majorMinorPatch.split("\\.");
        return new KafkaRelease(Integer.parseInt(parts[0]), Integer.parseInt(parts[1]));
    }

    @Override
    public ClusterSession start(ClusterSpecification spec) {
        if (preflight(spec, Set.of()) instanceof PreflightResult.Unsupported unsupported) {
            throw new BackendError.CapabilityMissing(unsupported.missing(), unsupported.reason());
        }
        ServerSocket reserved = KafkaInterposer.reserve(new InetSocketAddress(listenHost, port));
        ProvisionedCluster cluster = null;
        KafkaInterposer interposer = null;
        ExecutorService delivery = null;
        EventLog log = null;
        WitnessState state = null;
        try {
            cluster = provisioner.provision(new KafkaClusterProvisioner.ProvisioningRequest(advertisedHost, reserved.getLocalPort(), listenHost, options));
            createTopics(cluster.witnessBootstrap(), spec.topics());
            delivery = Executors.newCachedThreadPool(runnable -> {
                Thread thread = new Thread(runnable, "kestrel-kafka-events");
                thread.setDaemon(true);
                return thread;
            });
            log = new EventLog(Clock.systemUTC(), delivery, eventRetention);
            RuleEngine rules = new RuleEngine();
            interposer = new KafkaInterposer(reserved, cluster.clientListener(), cluster.brokerId(), log, rules,
                    TopicNames.throughWitness(cluster.witnessBootstrap()));
            state = new WitnessState(cluster.witnessBootstrap(), RealKafkaCapabilities.ADVERTISED.supported());
            // What the cluster really supports, asked of the broker itself on the witness listener, never of the interposer.
            var effective = cluster.kafkaRelease().matches("\\d+\\.\\d+(\\.\\d+)?")
                    ? java.util.Optional.of(new ClusterCompatibility(Map.of(new BrokerId(cluster.brokerId()),
                            new CompatibilityProfile(release(cluster.kafkaRelease()),
                                    ApiVersionsProbe.read(cluster.witnessBootstrap()), Map.of()))))
                    : java.util.Optional.<ClusterCompatibility>empty();
            return new RealKafkaSession(
                    new ClusterSessionId("kafka-" + SESSIONS.incrementAndGet()),
                    new BootstrapEndpoints(List.of(advertisedHost + ":" + reserved.getLocalPort())),
                    cluster, interposer, log, rules, delivery, state, effective,
                    RealKafkaSession.cleanupOf(interposer, state, log, delivery, cluster));
        } catch (RuntimeException failed) {
            // Whatever started is released, each step on its own so that none keeps another from running, and the failure that
            // stopped the start stays the one that is reported: a failed release is attached to it, never put in its place.
            Cleanup started = new Cleanup().add("port reservation", () -> closeQuietly(reserved));
            if (cluster != null) {
                started.add("cluster", cluster::close);
            }
            if (delivery != null) {
                started.add("event delivery", delivery::shutdownNow);
            }
            if (log != null) {
                started.add("event log", log::close);
            }
            if (state != null) {
                started.add("witness state", state::close);
            }
            if (interposer != null) {
                started.add("interposer", interposer::close);
            }
            RuntimeException release = started.run();
            if (release != null && release != failed) {
                failed.addSuppressed(release);
            }
            throw failed;
        }
    }

    private void createTopics(String witnessBootstrap, List<TopicSpec> topics) {
        if (topics.isEmpty()) {
            return;
        }
        Properties config = startupAdminConfig(witnessBootstrap, startupSeconds);
        Duration bound = Duration.ofSeconds(startupSeconds);
        try (Admin admin = Admin.create(config)) {
            List<NewTopic> created = new ArrayList<>();
            for (TopicSpec topic : topics) {
                created.add(new NewTopic(topic.name(), topic.partitions(), (short) 1).configs(topic.configs()));
            }
            admin.createTopics(created).all().get(bound.toSeconds(), TimeUnit.SECONDS);
            // A topic exists once the controller says so; a client may still meet a partition with no leader. Wait for leaders.
            long deadline = System.nanoTime() + bound.toNanos();
            while (true) {
                boolean ready = true;
                Map<String, TopicDescription> described =
                        admin.describeTopics(topics.stream().map(TopicSpec::name).toList()).allTopicNames()
                                .get(bound.toSeconds(), TimeUnit.SECONDS);
                for (TopicDescription description : described.values()) {
                    for (TopicPartitionInfo partition : description.partitions()) {
                        ready &= partition.leader() != null;
                    }
                }
                if (ready) {
                    return;
                }
                if (System.nanoTime() > deadline) {
                    throw new BackendError.Timeout("the topics have no leaders after " + bound);
                }
                Thread.sleep(100);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new BackendError.Cancelled("interrupted while creating the topics");
        } catch (ExecutionException | java.util.concurrent.TimeoutException e) {
            throw new BackendError.TransportFailure("the topics could not be created through the witness listener", e);
        }
    }

    /**
     * The admin client of the startup: every request, and the whole of a call, ends within the startup bound. The API timeout matters
     * as much as the request timeout: closing a client waits for the calls it still has pending, and a call that the caller has
     * stopped waiting for ends only at its API timeout, 60 seconds unless set, so a start that fails would report its failure a
     * minute after the bound it was given.
     */
    static Properties startupAdminConfig(String witnessBootstrap, int startupSeconds) {
        int boundMillis = (int) TimeUnit.SECONDS.toMillis(startupSeconds);
        Properties config = new Properties();
        config.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, witnessBootstrap);
        config.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, boundMillis);
        config.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, boundMillis);
        return config;
    }

    private static void closeQuietly(ServerSocket socket) {
        try {
            socket.close();
        } catch (java.io.IOException ignored) {
            // The reservation is being abandoned; nothing more to release.
        }
    }
}
