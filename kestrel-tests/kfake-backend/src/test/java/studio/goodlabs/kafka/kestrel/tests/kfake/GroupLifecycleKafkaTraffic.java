// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.contract.GroupLifecycleContract;

/** Unmodified Apache Kafka consumers that poll in the background and record what their rebalances did to them. */
final class GroupLifecycleKafkaTraffic implements GroupLifecycleContract.GroupLifecycleTraffic {

    @Override
    public GroupLifecycleContract.LifecycleMember start(
            ClusterSession session,
            String group,
            GroupLifecycleContract.Protocol protocol,
            GroupLifecycleContract.Strategy strategy,
            Duration sessionTimeout) {
        return new Member(session, group, protocol, strategy, sessionTimeout);
    }

    private static final class Member implements GroupLifecycleContract.LifecycleMember {
        private final KafkaConsumer<byte[], byte[]> consumer;
        private final Thread poller;
        private final Set<Integer> owned = new ConcurrentSkipListSet<>();
        private final List<Set<Integer>> revocations = new CopyOnWriteArrayList<>();
        private final Object monitor = new Object();
        private volatile boolean stop;

        Member(ClusterSession session, String group, GroupLifecycleContract.Protocol protocol,
                GroupLifecycleContract.Strategy strategy, Duration sessionTimeout) {
            Properties config = new Properties();
            config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, KafkaTraffic.bootstrap(session));
            config.put(ConsumerConfig.GROUP_ID_CONFIG, group);
            config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
            config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
            config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
            config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
            if (protocol == GroupLifecycleContract.Protocol.CONSUMER) {
                config.put(ConsumerConfig.GROUP_PROTOCOL_CONFIG, "consumer");
            } else {
                config.put(ConsumerConfig.GROUP_PROTOCOL_CONFIG, "classic");
                config.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, Long.toString(sessionTimeout.toMillis()));
                config.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, Long.toString(Math.max(300, sessionTimeout.toMillis() / 3)));
                config.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, strategy == GroupLifecycleContract.Strategy.COOPERATIVE
                        ? "org.apache.kafka.clients.consumer.CooperativeStickyAssignor"
                        : "org.apache.kafka.clients.consumer.RangeAssignor");
            }
            consumer = new KafkaConsumer<>(config);
            consumer.subscribe(List.of(GroupLifecycleContract.TOPIC), new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                    if (!partitions.isEmpty()) {
                        Set<Integer> revoked = new TreeSet<>();
                        partitions.forEach(p -> revoked.add(p.partition()));
                        revocations.add(revoked);
                        revoked.forEach(owned::remove);
                        signal();
                    }
                }

                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                    partitions.forEach(p -> owned.add(p.partition()));
                    signal();
                }

                @Override
                public void onPartitionsLost(Collection<TopicPartition> partitions) {
                    partitions.forEach(p -> owned.remove(p.partition()));
                    signal();
                }
            });
            poller = new Thread(() -> {
                while (!stop) {
                    try {
                        consumer.poll(Duration.ofMillis(100));
                    } catch (RuntimeException e) {
                        if (!stop) {
                            throw e;
                        }
                    }
                }
            }, "kestrel-test-lifecycle-member-" + group);
            poller.setDaemon(true);
            poller.start();
        }

        private void signal() {
            synchronized (monitor) {
                monitor.notifyAll();
            }
        }

        @Override
        public Set<Integer> owned() {
            return new TreeSet<>(owned);
        }

        @Override
        public List<Set<Integer>> revocations() {
            return new ArrayList<>(revocations);
        }

        @Override
        public boolean awaitOwned(int count, Duration bound) {
            long deadline = System.nanoTime() + bound.toNanos();
            synchronized (monitor) {
                while (owned.size() < count) {
                    long left = deadline - System.nanoTime();
                    if (left <= 0) {
                        return false;
                    }
                    try {
                        TimeUnit.NANOSECONDS.timedWait(monitor, left);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return false;
                    }
                }
                return true;
            }
        }

        @Override
        public void abandon() {
            stop = true;
            join();
            // A zero timeout does not wait for LeaveGroup to be sent: the group is not told, so only the session
            // timeout removes this member.
            consumer.close(Duration.ZERO);
        }

        @Override
        public void close() {
            if (!stop) {
                stop = true;
                join();
                consumer.close(Duration.ofSeconds(10));
            }
        }

        private void join() {
            try {
                poller.join(5_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
