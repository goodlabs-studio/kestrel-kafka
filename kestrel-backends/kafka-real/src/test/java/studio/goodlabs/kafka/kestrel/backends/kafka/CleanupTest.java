// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSessionId;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;

/**
 * Releasing a session, and a session that failed to start: every step is attempted, the cluster (a broker container) is released
 * even when an earlier step throws, the failure that stopped a start is the one reported, and a release that failed can be retried
 * without releasing anything twice. Injected failures stand in for what Docker would make hard to cause. Nothing here needs Docker.
 */
class CleanupTest {

    /** A cluster that records how often it was released and can be made to fail. */
    private static final class RecordingCluster implements ProvisionedCluster {
        final AtomicInteger closes = new AtomicInteger();
        final AtomicBoolean fail = new AtomicBoolean();

        @Override
        public InetSocketAddress clientListener() {
            return new InetSocketAddress("127.0.0.1", 1);
        }

        @Override
        public String witnessBootstrap() {
            return "127.0.0.1:1";
        }

        @Override
        public int brokerId() {
            return 1;
        }

        @Override
        public String kafkaRelease() {
            return "3.9.0";
        }

        @Override
        public String effectiveProfile() {
            return "recording";
        }

        @Override
        public void close() {
            closes.incrementAndGet();
            if (fail.get()) {
                throw new IllegalStateException("the container could not be stopped");
            }
        }
    }

    private static RealKafkaSession sessionOver(Cleanup cleanup, ProvisionedCluster cluster) {
        return new RealKafkaSession(new ClusterSessionId("s"), new BootstrapEndpoints(List.of("127.0.0.1:1")), cluster, null, null, null,
                null, null, Optional.empty(), cleanup);
    }

    @Test
    void everyStepIsAttemptedWhateverAnEarlierOneDoesAndTheFirstFailureIsTheOneReported() {
        List<String> ran = new ArrayList<>();
        Cleanup cleanup = new Cleanup()
                .add("last to run", () -> ran.add("last"))
                .add("middle", () -> {
                    ran.add("middle");
                    throw new IllegalStateException("middle failed");
                })
                .add("first to run", () -> {
                    ran.add("first");
                    throw new IllegalArgumentException("first failed");
                });

        RuntimeException failure = cleanup.run();

        assertThat(ran).as("later-added steps run first, and a failure stops none of them").containsExactly("first", "middle", "last");
        assertThat(failure).isInstanceOf(IllegalArgumentException.class).hasMessage("first failed");
        assertThat(failure.getSuppressed()).extracting(Throwable::getMessage).containsExactly("middle failed");
        assertThat(cleanup.pending()).containsExactly("first to run", "middle");
    }

    @Test
    void aStepThatSucceededIsNotRunAgainWhenTheCleanupIsRetried() {
        AtomicInteger good = new AtomicInteger();
        AtomicBoolean heals = new AtomicBoolean();
        Cleanup cleanup = new Cleanup().add("good", good::incrementAndGet).add("flaky", () -> {
            if (!heals.get()) {
                throw new IllegalStateException("not yet");
            }
        });

        assertThat(cleanup.run()).isNotNull();
        heals.set(true);
        assertThat(cleanup.run()).as("the retry releases what failed").isNull();
        assertThat(cleanup.run()).isNull();

        assertThat(good).as("and nothing twice").hasValue(1);
        assertThat(cleanup.pending()).isEmpty();
    }

    @Test
    void anErrorTheJvmCannotGoOnAfterPropagatesOnlyAfterTheRemainingStepsRan() {
        AtomicBoolean clusterReleased = new AtomicBoolean();
        Cleanup cleanup = new Cleanup().add("cluster", () -> clusterReleased.set(true)).add("fatal", () -> {
            throw new OutOfMemoryError("out of memory");
        });

        assertThatThrownBy(cleanup::run).isInstanceOf(OutOfMemoryError.class);

        assertThat(clusterReleased).as("the container is still released").isTrue();
    }

    @Test
    void aSessionWhoseObservationOrInterposerOrStateCleanupThrowsStillStopsTheCluster() {
        RecordingCluster cluster = new RecordingCluster();
        Cleanup cleanup = new Cleanup()
                .add("cluster", cluster::close)
                .add("event log", () -> {
                    throw new IllegalStateException("the log would not close");
                })
                .add("witness state", () -> {
                    throw new IllegalStateException("the admin client would not close");
                })
                .add("interposer", () -> {
                    throw new IllegalStateException("the interposer would not close");
                });
        RealKafkaSession session = sessionOver(cleanup, cluster);

        assertThatThrownBy(session::close).isInstanceOf(IllegalStateException.class).hasMessage("the interposer would not close")
                .satisfies(thrown -> assertThat(thrown.getSuppressed()).extracting(Throwable::getMessage)
                        .containsExactly("the admin client would not close", "the log would not close"));

        assertThat(cluster.closes).as("the broker was stopped even though three steps before it threw").hasValue(1);
    }

    @Test
    void aFailedCloseCanBeRetriedAndReleasesOnlyWhatStillFailed() {
        RecordingCluster cluster = new RecordingCluster();
        cluster.fail.set(true);
        Cleanup cleanup = new Cleanup().add("cluster", cluster::close);
        RealKafkaSession session = sessionOver(cleanup, cluster);

        assertThatThrownBy(session::close).hasMessage("the container could not be stopped");
        cluster.fail.set(false);
        session.close();
        session.close();

        assertThat(cluster.closes).as("once for the failure, once for the retry that worked, and not again").hasValue(2);
        assertThat(cleanup.pending()).isEmpty();
    }

    @Test
    void aStartThatFailsStopsTheClusterAndReportsTheFailureThatStoppedIt() {
        RecordingCluster cluster = new RecordingCluster();
        ClusterSpecification spec = new ClusterSpecification(1, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 9));
        // the topics cannot be created on a witness listener nobody listens on, so the start fails after the cluster was provisioned
        RealKafkaBackend backend = new RealKafkaBackend(provisionerOf(cluster), Map.of(), "127.0.0.1", 0, "127.0.0.1", 1, 1_000);

        assertThatThrownBy(() -> backend.start(spec)).isInstanceOf(BackendError.class);

        assertThat(cluster.closes).as("the cluster the failed start provisioned was stopped").hasValue(1);
    }

    @Test
    void aClusterThatCannotBeStoppedAfterAFailedStartDoesNotReplaceTheFailureThatStoppedTheStart() {
        RecordingCluster cluster = new RecordingCluster();
        cluster.fail.set(true);
        ClusterSpecification spec = new ClusterSpecification(1, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 9));
        RealKafkaBackend backend = new RealKafkaBackend(provisionerOf(cluster), Map.of(), "127.0.0.1", 0, "127.0.0.1", 1, 1_000);

        assertThatThrownBy(() -> backend.start(spec))
                .as("the reported failure is why the start failed, with the failed release attached to it")
                .isInstanceOf(BackendError.TransportFailure.class)
                .satisfies(thrown -> assertThat(thrown.getSuppressed()).anyMatch(s -> s.getMessage().contains("could not be stopped")));

        assertThat(cluster.closes).hasValue(1);
    }

    private static KafkaClusterProvisioner provisionerOf(ProvisionedCluster cluster) {
        return new KafkaClusterProvisioner() {
            @Override
            public String name() {
                return "recording";
            }

            @Override
            public Set<String> options() {
                return Set.of();
            }

            @Override
            public Optional<Presentation> presentation(Map<String, String> options) {
                return Optional.empty();
            }

            @Override
            public ProvisionedCluster provision(ProvisioningRequest request) {
                return cluster;
            }
        };
    }
}
