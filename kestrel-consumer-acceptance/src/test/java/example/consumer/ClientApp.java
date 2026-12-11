// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package example.consumer;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/**
 * The system under test: an ordinary application with an unmodified Apache Kafka producer and consumer,
 * running in its own process. It knows nothing of KESTREL. Its argument is the bootstrap address, and it
 * talks to its owner over standard input and output:
 *
 * <ul>
 *   <li>it prints {@code ACK <n>} when record {@code n} is acknowledged and {@code READ <n>} when it reads it;
 *   <li>{@code MARK} on its input prints {@code MARKED <n>}, the first record sent after that moment;
 *   <li>{@code STOP} stops the producer, waits for everything sent to be acknowledged and prints
 *       {@code DONE <sent> <failed>}; it keeps consuming until {@code EXIT}.
 * </ul>
 */
public final class ClientApp {

    static final String TOPIC = "recovery-topic";
    static final int PARTITIONS = 6;

    private static final Object OUT = new Object();

    private ClientApp() {}

    private static void say(String line) {
        synchronized (OUT) {
            System.out.println(line);
            System.out.flush();
        }
    }

    public static void main(String[] args) throws Exception {
        String bootstrap = args[0];
        AtomicLong nextSequence = new AtomicLong();
        AtomicInteger failed = new AtomicInteger();
        Set<Long> acknowledged = ConcurrentHashMap.newKeySet();
        AtomicBoolean producing = new AtomicBoolean(true);
        AtomicBoolean consuming = new AtomicBoolean(true);
        Semaphore inFlight = new Semaphore(50);

        Properties producerConfig = new Properties();
        producerConfig.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        producerConfig.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        producerConfig.put(ProducerConfig.ACKS_CONFIG, "all");
        producerConfig.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, 50);
        producerConfig.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000);
        producerConfig.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 30_000);
        producerConfig.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        producerConfig.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(producerConfig);

        Properties consumerConfig = new Properties();
        consumerConfig.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        consumerConfig.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        consumerConfig.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        consumerConfig.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 100);
        consumerConfig.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000);
        consumerConfig.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(consumerConfig);
        List<TopicPartition> all = new ArrayList<>();
        for (int p = 0; p < PARTITIONS; p++) {
            all.add(new TopicPartition(TOPIC, p));
        }
        consumer.assign(all);

        Thread producingThread = new Thread(() -> {
            while (producing.get()) {
                try {
                    if (!inFlight.tryAcquire(100, TimeUnit.MILLISECONDS)) {
                        continue;
                    }
                    Thread.sleep(1); // a steady load, not a flood
                    long sequence = nextSequence.getAndIncrement();
                    byte[] value = ByteBuffer.allocate(Long.BYTES).putLong(sequence).array();
                    producer.send(new ProducerRecord<>(TOPIC, (int) (sequence % PARTITIONS), null, value), (metadata, error) -> {
                        inFlight.release();
                        if (error != null) {
                            failed.incrementAndGet();
                            say("FAIL " + sequence + " " + error);
                        } else {
                            acknowledged.add(sequence);
                            say("ACK " + sequence);
                        }
                    });
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }, "producer");
        Thread consumingThread = new Thread(() -> {
            try {
                while (consuming.get()) {
                    for (ConsumerRecord<byte[], byte[]> record : consumer.poll(Duration.ofMillis(100))) {
                        say("READ " + ByteBuffer.wrap(record.value()).getLong());
                    }
                }
            } catch (RuntimeException e) {
                if (consuming.get()) {
                    say("FAIL consumer " + e);
                }
            }
        }, "consumer");
        producingThread.start();
        consumingThread.start();
        say("RUNNING");

        BufferedReader commands = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        for (String command = commands.readLine(); command != null; command = commands.readLine()) {
            if (command.equals("MARK")) {
                say("MARKED " + nextSequence.get());
            } else if (command.equals("STOP")) {
                break;
            }
        }
        producing.set(false);
        producingThread.join(60_000);
        producer.flush();
        long sent = nextSequence.get();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (acknowledged.size() + failed.get() < sent && System.nanoTime() < deadline) {
            Thread.sleep(20);
        }
        say("DONE " + sent + " " + failed.get());
        // Still consuming: the owner reads what the consumer has read, then says EXIT (or closes the input).
        for (String command = commands.readLine(); command != null && !command.equals("EXIT"); command = commands.readLine()) {
            // nothing else is a command now
        }
        consuming.set(false);
        consumingThread.join(10_000);
        producer.close(Duration.ofSeconds(5));
        closeConsumer(consumer);
    }

    // close(Duration) is deprecated on the 4.x client line in favour of close(CloseOptions), which 3.x does not have; this
    // application runs on both lines (-Pkestrel.kafkaClients), so it keeps the call both share.
    @SuppressWarnings("deprecation")
    private static void closeConsumer(KafkaConsumer<?, ?> consumer) {
        consumer.close(Duration.ofSeconds(5));
    }
}
