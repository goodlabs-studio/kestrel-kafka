// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.time.Duration;
import java.util.HashMap;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;

/**
 * The reflective read of a native producer's identity is verified against the real client the module ships with, so a client upgrade
 * that moves the internals fails here, by name, rather than as a wrong experiment result. No broker is involved: the producers are
 * created and closed without ever sending, and a transactional producer holds -1 and -1 until it initializes.
 */
class ProducerIdentityProbeTest {
    private static KafkaProducer<byte[], byte[]> producer(boolean transactional) {
        var config = new HashMap<String, Object>();
        config.put("bootstrap.servers", "127.0.0.1:9");
        config.put("client.id", "identity-probe-test");
        if (transactional) {
            config.put("transactional.id", "identity-probe-test");
            config.put("enable.idempotence", true);
        } else {
            // The 3.x default is an idempotent producer, which does hold an identity; one without idempotence holds none.
            config.put("enable.idempotence", false);
            config.put("acks", "1");
        }
        return new KafkaProducer<>(config, new ByteArraySerializer(), new ByteArraySerializer());
    }

    /** The client line under test: the shipped 3.9 one unless the build selects another (-Pkestrel.kafkaClients). */
    private static final String CLIENT = KafkaClientsCompat.clientsVersion();
    private static final boolean BOUND_SERIES = CLIENT.startsWith(ProducerIdentityProbe.SUPPORTED_SERIES);

    @Test void theShippedClientIsTheSeriesTheProbeIsBoundTo() {
        String selected = System.getProperty("kestrel.kafkaClients");
        if (selected == null) {
            assertThat(CLIENT).startsWith(ProducerIdentityProbe.SUPPORTED_SERIES);
        } else {
            assertThat(CLIENT).as("the client line the build selected").isEqualTo(selected);
        }
    }

    @Test void onAnotherClientLineTheProbeRefusesExplicitly() {
        assumeFalse(BOUND_SERIES, "the client under test is the series the probe is bound to");
        var client = producer(true);
        try {
            assertThatThrownBy(() -> ProducerIdentityProbe.read(client)).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining(ProducerIdentityProbe.SUPPORTED_SERIES).hasMessageContaining(CLIENT);
        } finally {
            client.close(Duration.ZERO);
        }
    }

    @Test void aTransactionalProducerThatHasNotInitializedHoldsNoIdentity() {
        assumeTrue(BOUND_SERIES, "the probe reads the internals of " + ProducerIdentityProbe.SUPPORTED_SERIES + "x only");
        var client = producer(true);
        try {
            assertThat(ProducerIdentityProbe.read(client)).isEqualTo(new ProducerIdentityProbe.Identity(-1, -1));
        } finally {
            client.close(Duration.ZERO);
        }
    }

    @Test void aProducerThatIsNotTransactionalFailsExplicitlyInsteadOfReportingAnIdentity() {
        assumeTrue(BOUND_SERIES, "the probe reads the internals of " + ProducerIdentityProbe.SUPPORTED_SERIES + "x only");
        var client = producer(false);
        try {
            assertThatThrownBy(() -> ProducerIdentityProbe.read(client)).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("holds no transactional identity");
        } finally {
            client.close(Duration.ZERO);
        }
    }

    @Test void aClientOfAnotherSeriesFailsExplicitlyBeforeAnyInternalIsTouched() {
        var client = producer(true);
        try {
            assertThatThrownBy(() -> ProducerIdentityProbe.read(client, "4.0.0")).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining(ProducerIdentityProbe.SUPPORTED_SERIES).hasMessageContaining("4.0.0");
            assertThatThrownBy(() -> ProducerIdentityProbe.read(client, null)).isInstanceOf(IllegalStateException.class);
        } finally {
            client.close(Duration.ZERO);
        }
    }
}
