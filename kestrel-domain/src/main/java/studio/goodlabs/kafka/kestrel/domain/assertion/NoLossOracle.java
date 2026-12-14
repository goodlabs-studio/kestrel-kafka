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
 * No acknowledged input was lost (#69, R04): every record the workload saw acknowledged is in the log of its
 * partition. The log is read by witnesses, one per partition ({@code StateQuery.LogRead}), taken after the
 * workload has finished; identities are matched, never counted, because a duplicate of one record would
 * otherwise hide the loss of another. A record the client never saw acknowledged may or may not be there and
 * is not judged.
 *
 * <p>What the workload saw acknowledged is read as {@link NoUnjustifiedDuplicatesOracle} reads what it sent: from the
 * typed receipts of its operations when there are any (an acknowledgement without an error, identified by key and
 * value on its topic-partition), otherwise from the untyped {@link KafkaWorkloadReport}.
 *
 * <p>It fails closed: with no acknowledged input there is nothing to say, a partition no witness covers is
 * not decided by another, and a log read that stopped at its bound, or was read with an isolation too weak for
 * the workload's delivery promise, ends the run {@code Invalid}. A backend that cannot read the log is
 * {@code Unsupported} before anything is provisioned, because the assertion requires the log capability.
 */
public final class NoLossOracle implements EvidenceAssertion {

    private final List<String> logWitnesses;

    public NoLossOracle(List<String> logWitnesses) {
        this.logWitnesses = List.copyOf(Objects.requireNonNull(logWitnesses, "logWitnesses"));
        LogEvidence.requirements(this.logWitnesses);
    }

    /** The log witnesses it reads, one per partition. */
    public List<String> logWitnesses() {
        return logWitnesses;
    }

    @Override
    public String name() {
        return "no acknowledged input was lost";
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
        List<InputRecord> acknowledged = report.inputs().stream().filter(InputRecord::acknowledged).toList();
        if (acknowledged.isEmpty()) {
            throw new AssertionEvidenceException("the workload acknowledged nothing, so there is no input whose "
                    + "loss could be judged");
        }
        Map<TopicPartition, Map<String, Integer>> log = LogEvidence.copies(evidence, logWitnesses, claim);
        LogEvidence.requireCovered(acknowledged, log);
        List<String> lost = new ArrayList<>();
        for (InputRecord input : acknowledged) {
            if (!log.get(input.partition()).containsKey(input.identity())) {
                lost.add(input.identity() + " (" + input.partition() + ")");
            }
        }
        return lost.isEmpty()
                ? AssertionResult.pass(name())
                : AssertionResult.fail(name(), lost.size() + " acknowledged input(s) are not in the log: " + lost);
    }

    /** Value equality: two oracles with the same parameters make the same judgement. */
    @Override public boolean equals(Object other) {
        return other instanceof NoLossOracle that && java.util.Objects.equals(logWitnesses, that.logWitnesses);
    }

    @Override public int hashCode() { return java.util.Objects.hash(logWitnesses); }
}
