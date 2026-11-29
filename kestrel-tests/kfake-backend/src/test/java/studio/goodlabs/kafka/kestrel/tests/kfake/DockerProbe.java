// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/**
 * The Apache Kafka half of the Docker-network reachability witness (#55). It is run by
 * {@code DockerReachabilityWitness} inside a container on a Docker network (as a single-file source program on
 * a JDK image, so it must stay self-contained: the JDK and kafka-clients only), where an unmodified Kafka client has
 * to reach every broker at the address it advertises. Usage: bootstrap, expected advertised host, topic,
 * partitions. It prints {@code PROBE-OK ...} and exits 0 only when it did.
 */
public final class DockerProbe {

    private DockerProbe() {}

    public static void main(String[] args) throws Exception {
        String bootstrap = args[0];
        String host = args[1];
        String topic = args[2];
        int partitions = Integer.parseInt(args[3]);

        Properties common = new Properties();
        common.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        common.put(CommonClientConfigs.REQUEST_TIMEOUT_MS_CONFIG, "15000");

        TreeSet<String> advertised = new TreeSet<>();
        try (Admin admin = Admin.create(common)) {
            for (var node : admin.describeCluster().nodes().get(30, TimeUnit.SECONDS)) {
                advertised.add(node.id() + "=" + node.host() + ":" + node.port());
                if (!node.host().equals(host)) {
                    throw new AssertionError("broker " + node.id() + " is advertised as " + node.host() + ", not at " + host);
                }
            }
        }

        Properties producerConfig = new Properties();
        producerConfig.putAll(common);
        producerConfig.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        producerConfig.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        producerConfig.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "30000");
        producerConfig.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "30000");
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(producerConfig)) {
            for (int p = 0; p < partitions; p++) {
                producer.send(new ProducerRecord<>(topic, p, null, ("p" + p).getBytes())).get(30, TimeUnit.SECONDS);
            }
        }

        Properties consumerConfig = new Properties();
        consumerConfig.putAll(common);
        consumerConfig.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        consumerConfig.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        consumerConfig.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, "100");
        List<org.apache.kafka.common.TopicPartition> assigned = new ArrayList<>();
        for (int p = 0; p < partitions; p++) {
            assigned.add(new org.apache.kafka.common.TopicPartition(topic, p));
        }
        int read = 0;
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(consumerConfig)) {
            consumer.assign(assigned);
            consumer.seekToBeginning(assigned);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(45);
            while (read < partitions && System.nanoTime() < deadline) {
                read += consumer.poll(Duration.ofMillis(200)).count();
            }
        }
        if (read != partitions) {
            throw new AssertionError("read " + read + " of " + partitions + " records");
        }
        System.out.println("PROBE-OK client=apache-kafka-java brokers=" + advertised.size()
                + " advertised=" + String.join(",", advertised) + " produced=" + partitions + " consumed=" + read);
    }
}
