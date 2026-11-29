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
            Evidence evidence, List<String> logWitnesses, DeliverySemantics semantics) {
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
                byte[] key = record.key();
                if (key != null) {
                    counts.merge(new String(key, StandardCharsets.UTF_8), 1, Integer::sum);
                }
            }
            byPartition.put(read.partition(), counts);
        }
        return byPartition;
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
