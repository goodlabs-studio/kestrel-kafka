// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.kafka;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicCollection;
import org.apache.kafka.common.Uuid;

/**
 * The names of the topics a Produce names only by id (version 13 and later, KIP-516), so that a rule that selects a topic by name
 * matches the request whichever way the client addressed it.
 *
 * <p>A name is what the broker itself answers for the id, never a guess: an id the broker does not answer for, in time, stays
 * unresolved, and a rule by name does not match it. Answers are kept for the life of the session, because a topic id names one
 * topic for the life of a cluster; a failed lookup is not kept, so the next request asks again.
 */
interface TopicNames extends AutoCloseable {

    /** The names the broker answers for {@code topicIds}, by id; an id without an answer is absent. */
    Map<String, String> namesOf(Set<String> topicIds);

    @Override
    default void close() {}

    /** Resolves nothing: every id stays unresolved. */
    TopicNames NONE = topicIds -> Map.of();

    /**
     * Asks the broker through the witness listener, as a Kafka proxy asks its cluster on a cache miss (a Metadata lookup by
     * topic id), not through the client's connection, so the lookup never appears among the requests the workload is judged on.
     */
    static TopicNames throughWitness(String witnessBootstrap) {
        return new Witness(witnessBootstrap);
    }

    final class Witness implements TopicNames {

        private static final long LOOKUP_MILLIS = 5_000;

        private final String witnessBootstrap;
        private final Map<String, String> known = new ConcurrentHashMap<>();
        /** Created on the first id there is to ask about, so a session whose client never sends one (3.x) opens nothing. */
        private Admin admin;
        private boolean closed;

        Witness(String witnessBootstrap) {
            this.witnessBootstrap = witnessBootstrap;
        }

        /** The admin client, created on first use; none once closed. */
        private synchronized Admin admin() {
            if (closed) {
                return null;
            }
            if (admin == null) {
                Properties config = new Properties();
                config.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, witnessBootstrap);
                config.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, (int) LOOKUP_MILLIS);
                config.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, (int) LOOKUP_MILLIS);
                admin = Admin.create(config);
            }
            return admin;
        }

        @Override
        public Map<String, String> namesOf(Set<String> topicIds) {
            Map<String, String> names = new HashMap<>();
            Set<Uuid> missing = new HashSet<>();
            for (String id : topicIds) {
                String name = known.get(id);
                if (name != null) {
                    names.put(id, name);
                    continue;
                }
                try {
                    missing.add(Uuid.fromString(id));
                } catch (IllegalArgumentException notAnId) {
                    // Not a topic id (the decoder's placeholder for a topic with neither name nor id): nothing to ask.
                }
            }
            if (missing.isEmpty()) {
                return names;
            }
            Admin client = admin();
            if (client == null) {
                return names;
            }
            Map<Uuid, KafkaFuture<TopicDescription>> answers;
            try {
                answers = client.describeTopics(TopicCollection.ofTopicIds(missing)).topicIdValues();
            } catch (RuntimeException closedOrRefused) {
                // The witness is closing or refused the lookup: every missing id stays unresolved.
                return names;
            }
            for (Map.Entry<Uuid, KafkaFuture<TopicDescription>> answer : answers.entrySet()) {
                try {
                    String name = answer.getValue().get(LOOKUP_MILLIS, TimeUnit.MILLISECONDS).name();
                    known.put(answer.getKey().toString(), name);
                    names.put(answer.getKey().toString(), name);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return names;
                } catch (ExecutionException | TimeoutException unanswered) {
                    // Unknown to the broker, or no answer in time: the id stays unresolved, and it is asked again next time.
                }
            }
            return names;
        }

        @Override
        public void close() {
            Admin created;
            synchronized (this) {
                closed = true;
                created = admin;
                admin = null;
            }
            if (created != null) {
                created.close(java.time.Duration.ofSeconds(5));
            }
        }
    }
}
