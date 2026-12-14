// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import studio.goodlabs.kafka.kestrel.domain.assertion.EvidenceAssertion.WitnessRequirement;
import studio.goodlabs.kafka.kestrel.domain.assertion.KafkaWorkloadReport.DeliverySemantics;
import studio.goodlabs.kafka.kestrel.domain.assertion.KafkaWorkloadReport.InputRecord;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/** What the log oracles share: the log witnesses as the copies of each identity per partition, or why they cannot be read as one. */
final class LogEvidence {

    private LogEvidence() {}

    static List<WitnessRequirement> requirements(List<String> logWitnesses) {
        if (logWitnesses.isEmpty()) {
            throw new IllegalArgumentException("an oracle over the log reads at least one log witness");
        }
        List<WitnessRequirement> needs = new ArrayList<>();
        for (String name : logWitnesses) {
            needs.add(WitnessRequirement.unordered(name, "log"));
        }
        return List.copyOf(needs);
    }

    /**
     * The identity of each record of every partition covered, with how many copies the log holds. A log that
     * was read only up to a bound, or read with an isolation weaker than the workload's delivery needs, cannot
     * show a record missing or a duplicate absent, so it throws instead of answering.
     */
    static Map<TopicPartition, Map<String, Integer>> copies(
            Evidence evidence, List<String> logWitnesses, Claim claim) {
        DeliverySemantics semantics = claim.report().semantics();
        Map<TopicPartition, Map<String, Integer>> byPartition = new HashMap<>();
        for (String name : logWitnesses) {
            StateSnapshot snapshot = evidence.witness(name);
            if (!(snapshot.query() instanceof StateQuery.LogRead read)
                    || !(snapshot.answer() instanceof StateAnswer.Present present)
                    || !(present.value() instanceof StateValue.LogValue log)) {
                throw new AssertionEvidenceException("witness " + name + " is not a present log read");
            }
            if (!log.complete()) {
                throw new AssertionEvidenceException("the log of " + read.partition() + " (witness " + name
                        + ") was read only up to its bound of " + read.maxRecords() + " records: a read that stopped "
                        + "at its bound cannot show a record missing or a duplicate absent");
            }
            if (semantics == DeliverySemantics.EXACTLY_ONCE && read.isolation() != ReadIsolation.READ_COMMITTED) {
                throw new AssertionEvidenceException("the workload promised exactly-once, which only a READ_COMMITTED "
                        + "read of " + read.partition() + " can show (witness " + name + " was " + read.isolation() + ")");
            }
            if (byPartition.containsKey(read.partition())) {
                throw new AssertionEvidenceException("two log witnesses cover " + read.partition()
                        + ": the oracle would not know which one to believe");
            }
            Map<String, Integer> counts = new HashMap<>();
            for (StateValue.LogRecord record : log.records()) {
                String identity = claim.typed() ? typedIdentity(record.key(), record.value()) : keyIdentity(record.key());
                if (identity != null) {
                    counts.merge(identity, 1, Integer::sum);
                }
            }
            byPartition.put(read.partition(), counts);
        }
        return byPartition;
    }

    private static String keyIdentity(byte[] key) {
        return key == null ? null : new String(key, StandardCharsets.UTF_8);
    }

    /** The identity of a record the operations sent, as the log shows it: null when its bytes are not text, since no receipt can name such a record. */
    private static String typedIdentity(byte[] key, byte[] value) {
        String k = key == null ? null : text(key);
        String v = value == null ? null : text(value);
        return (key != null && k == null) || v == null ? null : typedIdentity(k, v);
    }

    /** Injective by construction: the length of a key states where it ends, and a null key has no length. */
    static String typedIdentity(String key, String value) {
        return (key == null ? "" : "key[" + key.length() + "]=" + key + " ") + "value=" + value;
    }

    private static String text(byte[] bytes) {
        String text = new String(bytes, StandardCharsets.UTF_8);
        return java.util.Arrays.equals(text.getBytes(StandardCharsets.UTF_8), bytes) ? text : null;
    }

    /**
     * What the workload said it sent. Either the untyped report of a workload that counts its own sends, or the typed receipts of the
     * operations that performed them: each send an operation reports and attempted (an acknowledgement of a {@code Produce}, of an await that drained a queue or of
     * a seed, whether the client saw it succeed or fail, but not one that was definitively not attempted) is one send of the record it carries, identified by its key and value on its topic-partition,
     * and a send the client saw acknowledged is an acknowledged input. A retry inside the client is not a send the operation reports, so it justifies
     * no copy; a record an application sends again as an operation of its own is one more send. Two claims at once are never both believed.
     */
    record Claim(KafkaWorkloadReport report, boolean typed) {}

    static Claim claim(Evidence evidence) {
        var untyped = evidence.reported(KafkaWorkloadReport.class);
        var typed = evidence.reported(ClientOperationReport.class);
        if (untyped.isPresent() && typed.isPresent()) {
            throw new AssertionEvidenceException("the workload made two claims of what it sent (a report of its own and the receipts of its "
                    + "operations): the oracle would not know which one to believe");
        }
        if (typed.isEmpty()) {
            return new Claim(evidence.workload(KafkaWorkloadReport.class), false);
        }
        Map<String, int[]> sends = new java.util.LinkedHashMap<>();
        Map<String, TopicPartition> partitions = new HashMap<>();
        for (ClientOperationReport.Receipt receipt : typed.get().receipts()) {
            List<ClientOperationReport.Ack> acks = receipt instanceof ClientOperationReport.Produced produced ? produced.acks()
                    : receipt instanceof ClientOperationReport.Seeded seeded ? List.of(seeded.ack()) : List.of();
            for (ClientOperationReport.Ack ack : acks) {
                if (!ack.attempted()) {
                    continue; // a record the client never tried to send cannot be in the log, so it justifies no copy
                }
                TopicPartition partition = new TopicPartition(ack.topic(), ack.partition());
                String identity = typedIdentity(ack.key(), ack.value());
                String id = partition.topic() + "/" + partition.partition() + " " + identity;
                partitions.put(id, partition);
                int[] count = sends.computeIfAbsent(id, k -> new int[2]);
                count[0]++;
                if (ack.acknowledged()) {
                    count[1] = 1;
                }
            }
        }
        if (sends.isEmpty()) {
            throw new AssertionEvidenceException("the operations reported no send of a record, so there is nothing whose loss "
                    + "or duplication could be judged");
        }
        List<InputRecord> inputs = new ArrayList<>();
        sends.forEach((id, count) -> inputs.add(new InputRecord(id.substring(id.indexOf(' ') + 1), partitions.get(id), count[0], count[1] == 1)));
        return new Claim(new KafkaWorkloadReport(inputs, DeliverySemantics.AT_LEAST_ONCE), true);
    }

    /** Every input the oracle judges must be on a partition some log witness covers: another partition's log says nothing about it. */
    static void requireCovered(Iterable<InputRecord> inputs, Map<TopicPartition, Map<String, Integer>> byPartition) {
        for (InputRecord input : inputs) {
            if (!byPartition.containsKey(input.partition())) {
                throw new AssertionEvidenceException("record " + input.identity() + " was sent to " + input.partition()
                        + " and no log witness covers that partition");
            }
        }
    }
}
