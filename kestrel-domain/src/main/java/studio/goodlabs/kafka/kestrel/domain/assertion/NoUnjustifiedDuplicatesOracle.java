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
 * <p>What the workload sent is read from the typed receipts of the operations that sent it when there are
 * any ({@link ClientOperationReport}: each send an operation reports justifies one copy of that record, identified
 * by key and value on its topic-partition, and a record an application sends again as an operation of its own is
 * one more send; a retry inside the client is not reported and justifies none), and otherwise from the untyped
 * {@link KafkaWorkloadReport} of a workload that counts its own sends. Both are claims of the performer, never
 * broker witnesses, and two at once are never believed.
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

    /** The log witnesses it reads, one per partition. */
    public List<String> logWitnesses() {
        return logWitnesses;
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
        LogEvidence.Claim claim = LogEvidence.claim(evidence);
        KafkaWorkloadReport report = claim.report();
        Map<TopicPartition, Map<String, Integer>> log = LogEvidence.copies(evidence, logWitnesses, claim);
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
