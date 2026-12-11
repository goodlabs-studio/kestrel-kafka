// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import studio.goodlabs.kafka.kestrel.domain.assertion.KafkaWorkloadReport.InputRecord;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;

/**
 * No record is in the log more often than the workload could justify (#69, R06): at most as many copies as it
 * sent the record when its delivery is at-least-once, and one when it promised exactly-once. A record the
 * workload never reported is not judged here, and attribution of a duplicate to anything but the workload's
 * own retries (a product-induced duplicate) is for the consumer of the library to add, not this oracle.
 *
 * <p>Like {@link NoLossOracle} it reads one complete log witness per partition and ends the run {@code Invalid}
 * rather than pass on a read that stopped at its bound or was weaker than the workload's delivery promise.
 */
public final class NoUnjustifiedDuplicatesOracle implements EvidenceAssertion {

    private final List<String> logWitnesses;

    public NoUnjustifiedDuplicatesOracle(List<String> logWitnesses) {
        this.logWitnesses = List.copyOf(Objects.requireNonNull(logWitnesses, "logWitnesses"));
        LogEvidence.requirements(this.logWitnesses);
    }

    @Override
    public String name() {
        return "no record is duplicated beyond what its retries justify";
    }

    @Override
    public List<WitnessRequirement> witnesses() {
        return LogEvidence.requirements(logWitnesses);
    }

    @Override
    public boolean requiresWorkload() {
        return true;
    }

    @Override
    public AssertionResult evaluate(Evidence evidence) {
        KafkaWorkloadReport report = evidence.workload(KafkaWorkloadReport.class);
        Map<TopicPartition, Map<String, Integer>> log = LogEvidence.copies(evidence, logWitnesses, report.semantics());
        LogEvidence.requireCovered(report.inputs(), log);
        List<String> duplicated = new ArrayList<>();
        for (InputRecord input : report.inputs()) {
            int copies = log.get(input.partition()).getOrDefault(input.identity(), 0);
            int justified = report.justifiedCopies(input);
            if (copies > justified) {
                duplicated.add(input.identity() + " (" + input.partition() + "): " + copies + " copies, "
                        + justified + " justified");
            }
        }
        return duplicated.isEmpty()
                ? AssertionResult.pass(name())
                : AssertionResult.fail(name(), duplicated.size() + " record(s) are duplicated: " + duplicated);
    }

    /** Value equality: two oracles with the same parameters make the same judgement. */
    @Override public boolean equals(Object other) {
        return other instanceof NoUnjustifiedDuplicatesOracle that && java.util.Objects.equals(logWitnesses, that.logWitnesses);
    }

    @Override public int hashCode() { return java.util.Objects.hash(logWitnesses); }
}
