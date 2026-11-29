// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;

/**
 * What a Kafka producing workload reports (#69): the records it sent, under a deterministic identity, and for
 * each how often it sent it and whether the client saw it acknowledged. It is <em>client-reported application
 * evidence</em> (ADR-0006 section 1): KESTREL never presents it as a broker witness or an event, and an oracle
 * reads the broker side from the witnesses.
 *
 * <p>The identity is the record's key as UTF-8: the one convention the first oracles read in the log, so the
 * workload must key every record it reports by its identity. {@code semantics} says what the workload's
 * client promised, because what a retry justifies depends on it.
 */
public record KafkaWorkloadReport(List<InputRecord> inputs, DeliverySemantics semantics) implements WorkloadObservations {

    /** What delivery the workload's producer promised. */
    public enum DeliverySemantics {
        /** Retries may legitimately leave a record in the log once for each time it was sent. */
        AT_LEAST_ONCE,
        /** A retry never justifies a second copy: the producer is idempotent or transactional. */
        EXACTLY_ONCE
    }

    /**
     * One record the workload sent: its identity, the partition it was sent to, how many times it was sent
     * (at least once) and whether the client saw an acknowledgment for it.
     */
    public record InputRecord(String identity, TopicPartition partition, int sends, boolean acknowledged) {
        public InputRecord {
            Objects.requireNonNull(identity, "identity");
            if (identity.isEmpty()) {
                throw new IllegalArgumentException("a record identity must not be empty");
            }
            Objects.requireNonNull(partition, "partition");
            if (sends < 1) {
                throw new IllegalArgumentException("a reported record was sent at least once: " + sends);
            }
        }
    }

    public KafkaWorkloadReport {
        inputs = List.copyOf(inputs);
        Objects.requireNonNull(semantics, "semantics");
        Set<String> seen = new HashSet<>();
        for (InputRecord input : inputs) {
            if (!seen.add(input.identity())) {
                throw new IllegalArgumentException("record identity " + input.identity() + " is reported twice");
            }
        }
    }

    /** How many copies of {@code input} a retry can justify. */
    public int justifiedCopies(InputRecord input) {
        return semantics == DeliverySemantics.EXACTLY_ONCE ? 1 : input.sends();
    }
}
