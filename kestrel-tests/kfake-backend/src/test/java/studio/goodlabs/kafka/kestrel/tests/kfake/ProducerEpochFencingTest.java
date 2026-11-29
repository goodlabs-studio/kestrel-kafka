// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.GrpcClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.contract.ObservationProbe;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.event.ProducerIdentity;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;

/**
 * D3-06: stale producer-epoch fencing, driven by two unmodified transactional producers that share a transactional id. The
 * second one's {@code initTransactions} bumps the epoch; the first, holding the old epoch, is fenced and can never commit.
 * The evidence is the client's own failure and the identities the backend observed on the wire: one producer id, two
 * epochs, the later one strictly greater. kfake models the identity state natively; this proves the observable behaviour,
 * it is not a fault rule (no capability is advertised for it).
 */
class ProducerEpochFencingTest {

    private static final ClusterSpecification SPEC =
            new ClusterSpecification(1, List.of(new TopicSpec("contract-topic", 1)), KafkaTarget.of(3, 7));

    private static SidecarProcess sidecar;

    @BeforeAll
    static void start() {
        sidecar = new SidecarProcess(0);
    }

    @AfterAll
    static void stop() {
        sidecar.close();
    }

    private static KafkaProducer<byte[], byte[]> transactional(ClusterSession session, String transactionalId) {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, KafkaTraffic.bootstrap(session));
        config.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, transactionalId);
        config.put(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, 60_000);
        config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 10_000);
        config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 20_000);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        return new KafkaProducer<>(config);
    }

    @Test
    void aProducerHoldingAStaleEpochIsFencedByTheNewerOneAndOnlyTheNewerOneCommits() throws Exception {
        try (ClusterSession session = GrpcClusterBackend.connect(sidecar.channel()).start(SPEC);
                KafkaTraffic traffic = new KafkaTraffic(sidecar);
                KafkaProducer<byte[], byte[]> stale = transactional(session, "txn-1");
                KafkaProducer<byte[], byte[]> current = transactional(session, "txn-1")) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.startOfSession());

            stale.initTransactions();
            stale.beginTransaction();
            stale.send(new ProducerRecord<>("contract-topic", 0, null, "stale".getBytes())).get();

            // The newer producer takes the transactional id over: the epoch moves, the stale one is fenced.
            current.initTransactions();
            current.beginTransaction();
            current.send(new ProducerRecord<>("contract-topic", 0, null, "current".getBytes())).get();

            assertThatThrownBy(stale::commitTransaction)
                    .as("the stale producer's commit is refused: it was fenced by the newer epoch")
                    .isInstanceOf(ProducerFencedException.class);
            current.commitTransaction();

            // The backend observed one producer id with two epochs, the later strictly greater.
            long boundary = traffic.lastRecordedSequence(session);
            assertThat(probe.awaitSequence(boundary, Duration.ofSeconds(10))).isTrue();
            List<ProducerIdentity> identities = probe.events().stream()
                    .filter(e -> e instanceof ScenarioEvent.RequestObserved r && r.api().equals(KnownKafkaIds.PRODUCE))
                    .map(e -> ((ScenarioEvent.RequestObserved) e).producer().orElseThrow())
                    .toList();
            assertThat(identities).as("both producers produced").hasSizeGreaterThanOrEqualTo(2);
            assertThat(identities.stream().map(ProducerIdentity::producerId).distinct().count())
                    .as("one transactional id is one producer id").isEqualTo(1);
            assertThat(identities.stream().map(ProducerIdentity::producerEpoch).distinct().count())
                    .as("with two epochs: the takeover bumped it").isEqualTo(2);
            assertThat(identities.get(identities.size() - 1).producerEpoch())
                    .as("the producer that committed holds the later epoch")
                    .isGreaterThan(identities.get(0).producerEpoch());
        }
    }
}
