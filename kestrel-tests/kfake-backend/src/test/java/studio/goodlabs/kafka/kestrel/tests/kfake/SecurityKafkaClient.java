// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.acl.AclBindingFilter;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.errors.ApiException;
import org.apache.kafka.common.protocol.Errors;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.contract.SecurityContract;
import studio.goodlabs.kafka.kestrel.contract.SecurityContract.Credentials;
import studio.goodlabs.kafka.kestrel.contract.SecurityContract.Outcome;

/** An unmodified Apache Kafka client configured for SASL the way a user configures it. */
final class SecurityKafkaClient implements SecurityContract.SecurityClient {

    private static final int BOUND_MS = 8_000;

    @Override
    public Outcome produce(ClusterSession session, Credentials credentials, String topic) {
        Properties config = producerConfig(session, credentials);
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(config)) {
            producer.send(new ProducerRecord<>(topic, 0, null, "v".getBytes())).get(BOUND_MS + 4_000, TimeUnit.MILLISECONDS);
            return Outcome.ok();
        } catch (Exception e) {
            return outcome(e);
        }
    }

    @Override
    public Outcome consume(ClusterSession session, Credentials credentials, String topic, String group) {
        Properties config = base(session, credentials);
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.ByteArrayDeserializer");
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.ByteArrayDeserializer");
        config.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(ConsumerConfig.GROUP_PROTOCOL_CONFIG, "classic");
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(config)) {
            consumer.subscribe(List.of(topic));
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(BOUND_MS);
            while (System.nanoTime() < deadline) {
                consumer.poll(Duration.ofMillis(500));
                if (!consumer.assignment().isEmpty()) {
                    return Outcome.ok();
                }
            }
            return Outcome.failed("the consumer was never assigned a partition");
        } catch (Exception e) {
            return outcome(e);
        }
    }

    @Override
    public Outcome produceTransactionally(ClusterSession session, Credentials credentials, String topic, String transactionalId) {
        Properties config = producerConfig(session, credentials);
        config.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, transactionalId);
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.RETRIES_CONFIG, Integer.toString(Integer.MAX_VALUE));
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(config)) {
            producer.initTransactions();
            producer.beginTransaction();
            producer.send(new ProducerRecord<>(topic, 0, null, "v".getBytes())).get(BOUND_MS, TimeUnit.MILLISECONDS);
            producer.commitTransaction();
            return Outcome.ok();
        } catch (Exception e) {
            return outcome(e);
        }
    }

    @Override
    public Outcome authenticate(ClusterSession session, Credentials credentials) {
        Properties config = base(session, credentials);
        config.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "4000");
        config.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, Integer.toString(BOUND_MS));
        try (Admin admin = Admin.create(config)) {
            admin.describeCluster().clusterId().get(BOUND_MS + 4_000, TimeUnit.MILLISECONDS);
            return Outcome.ok();
        } catch (Exception e) {
            return outcome(e);
        }
    }

    @Override
    public Outcome describeAcls(ClusterSession session, Credentials credentials) {
        Properties config = base(session, credentials);
        config.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "4000");
        config.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, Integer.toString(BOUND_MS));
        try (Admin admin = Admin.create(config)) {
            admin.describeAcls(AclBindingFilter.ANY).values().get(BOUND_MS + 4_000, TimeUnit.MILLISECONDS);
            return Outcome.ok();
        } catch (Exception e) {
            return outcome(e);
        }
    }

    private static Properties producerConfig(ClusterSession session, Credentials credentials) {
        Properties config = base(session, credentials);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.ByteArraySerializer");
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.ByteArraySerializer");
        config.put(ProducerConfig.ACKS_CONFIG, "1");
        config.put(ProducerConfig.RETRIES_CONFIG, "0");
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "false");
        config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, Integer.toString(BOUND_MS));
        config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "4000");
        config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, Integer.toString(BOUND_MS));
        config.put(ProducerConfig.LINGER_MS_CONFIG, "0");
        return config;
    }

    private static Properties base(ClusterSession session, Credentials credentials) {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, KafkaTraffic.bootstrap(session));
        credentials.mechanism().ifPresent(mechanism -> {
            config.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_PLAINTEXT");
            config.put(SaslConfigs.SASL_MECHANISM, mechanism.kafkaName());
            String module = mechanism == studio.goodlabs.kafka.kestrel.domain.cluster.SaslMechanism.PLAIN
                    ? "org.apache.kafka.common.security.plain.PlainLoginModule"
                    : "org.apache.kafka.common.security.scram.ScramLoginModule";
            config.put(SaslConfigs.SASL_JAAS_CONFIG, module + " required username=\"" + credentials.user()
                    + "\" password=\"" + credentials.password() + "\";");
        });
        return config;
    }

    /** The Kafka error the client reports, by what the client raised and not by timing. */
    private static Outcome outcome(Throwable e) {
        Throwable cause = e;
        while (cause instanceof ExecutionException && cause.getCause() != null) {
            cause = cause.getCause();
        }
        for (Throwable t = cause; t != null; t = t.getCause()) {
            if (t instanceof ApiException api && !(t instanceof org.apache.kafka.common.errors.TimeoutException)) {
                Errors error = Errors.forException(api);
                if (error != Errors.UNKNOWN_SERVER_ERROR) {
                    return Outcome.error(error.code(), describe(e));
                }
            }
        }
        return Outcome.failed(describe(e));
    }

    private static String describe(Throwable e) {
        StringBuilder text = new StringBuilder();
        for (Throwable t = e; t != null && text.length() < 400; t = t.getCause()) {
            text.append(t.getClass().getSimpleName()).append(": ").append(t.getMessage()).append(" <- ");
        }
        return text.toString();
    }
}
