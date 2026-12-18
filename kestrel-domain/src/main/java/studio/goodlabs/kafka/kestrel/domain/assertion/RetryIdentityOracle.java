// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.PartitionReference;
import studio.goodlabs.kafka.kestrel.domain.event.ProducerIdentity;
import studio.goodlabs.kafka.kestrel.domain.event.ResponseErrors;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.event.TopicReference;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;

/**
 * One isolated nontransactional Produce batch, retried after a disconnect before or after apply, or an explicitly
 * specified applied error, before a cooperative checkpoint. An unapplied disconnect also permits the plain producer profile.
 * Compares wire identity, not payload; a log offset is not a record witness.
 * The workload must quiesce the selected partition before the named witness is taken.
 */
public final class RetryIdentityOracle implements EvidenceAssertion {
    /** The action kind a backend records when an applied fault closes the connection (not a reset). */
    private static final String DISCONNECT = "disconnect";
    private final RuleId rule;
    private final TopicPartition partition;
    private final String after;
    private final OptionalInt appliedErrorCode;
    private final boolean beforeApply;
    private final boolean nonIdempotent;

    public RetryIdentityOracle(RuleId rule, TopicPartition partition, String after) {
        this(rule, partition, after, OptionalInt.empty());
    }

    public RetryIdentityOracle(RuleId rule, TopicPartition partition, String after, OptionalInt appliedErrorCode) {
        this(rule, partition, after, appliedErrorCode, false, false);
    }

    /** Before-apply disconnect: no append was made by the first request. Non-idempotent retries are safe only for this case. */
    public RetryIdentityOracle(RuleId rule, TopicPartition partition, String after, OptionalInt appliedErrorCode, boolean beforeApply, boolean nonIdempotent) {
        this.beforeApply = beforeApply;
        this.nonIdempotent = nonIdempotent;
        if (beforeApply && appliedErrorCode.isPresent() || nonIdempotent && !beforeApply)
            throw new IllegalArgumentException("non-idempotent retry requires a before-apply disconnect");
        this.rule = Objects.requireNonNull(rule);
        this.partition = Objects.requireNonNull(partition);
        this.after = Objects.requireNonNull(after);
        if (after.isBlank()) throw new IllegalArgumentException("a recovery witness is required");
        this.appliedErrorCode = Objects.requireNonNull(appliedErrorCode);
        if (appliedErrorCode.isPresent() && (appliedErrorCode.getAsInt() == 0 || appliedErrorCode.getAsInt() < Short.MIN_VALUE || appliedErrorCode.getAsInt() > Short.MAX_VALUE))
            throw new IllegalArgumentException("applied error must be a nonzero Kafka error code");
    }

    public RuleId rule() { return rule; }
    public TopicPartition partition() { return partition; }
    public String after() { return after; }
    public OptionalInt appliedErrorCode() { return appliedErrorCode; }

    public boolean beforeApply() { return beforeApply; }
    public boolean nonIdempotent() { return nonIdempotent; }

    @Override public String name() { return (nonIdempotent ? "non-idempotent retry for " : "idempotent retry identity for ") + rule.value(); }

    @Override public List<WitnessRequirement> witnesses() {
        return List.of(new WitnessRequirement(after, "partition-offsets", ConsistencyGuarantee.AT_LEAST_FRONTIER));
    }

    @Override public Set<CapabilityRequirement> requires() {
        Set<CapabilityRequirement> required = new LinkedHashSet<>(EvidenceAssertion.super.requires());
        for (var id : List.of(ObservationCapabilities.RULE_ARMED, ObservationCapabilities.FAULT_APPLIED,
                ObservationCapabilities.REQUEST_OBSERVED, ObservationCapabilities.PRODUCER_IDENTITY,
                ObservationCapabilities.PRODUCE_ACKS, ObservationCapabilities.RESPONSE_WRITTEN,
                ObservationCapabilities.RESPONSE_ERRORS)) {
            required.add(new CapabilityRequirement(id));
        }
        return Set.copyOf(required);
    }

    @Override public AssertionResult evaluate(Evidence evidence) {
        var witness = evidence.witness(after);
        if (!(witness.query() instanceof StateQuery.PartitionOffsets offsets)
                || !offsets.partitions().contains(partition) || witness.frontier().isEmpty()) {
            throw new AssertionEvidenceException("recovery witness does not order the selected partition");
        }
        long end = witness.frontier().getAsLong();
        var armed = evidence.trace().stream().filter(e -> e instanceof ScenarioEvent.RuleArmed a && a.ruleId().equals(rule))
                .map(e -> (ScenarioEvent.RuleArmed) e).toList();
        var applied = evidence.trace().stream().filter(e -> e instanceof ScenarioEvent.FaultApplied a && a.ruleId().equals(rule))
                .map(e -> (ScenarioEvent.FaultApplied) e).toList();
        if (armed.size() != 1 || applied.size() != 1) return AssertionResult.fail(name(), "expected one arming and one application");
        var fault = applied.get(0);
        long start = armed.get(0).sequence();
        if (fault.sequence() <= start || fault.sequence() > end
                || fault.phase() != (beforeApply ? RequestPhase.BEFORE_APPLY : RequestPhase.AFTER_APPLY_BEFORE_RESPONSE)
                || !fault.actionKind().equals(appliedErrorCode.isPresent() ? "return-error" : DISCONNECT)) {
            return AssertionResult.fail(name(), "expected declared fault phase and action in the retry window");
        }
        var target = new PartitionReference(new TopicReference.Resolved(partition.topic()), partition.partition());
        ProducerIdentity first = null;
        int attempts = 0;
        long firstRetrySequence = Long.MAX_VALUE;
        Set<RequestId> retries = new LinkedHashSet<>();
        for (var event : evidence.trace()) {
            if (!(event instanceof ScenarioEvent.RequestObserved request) || request.sequence() <= start
                    || request.sequence() > end || !request.api().equals(KnownKafkaIds.PRODUCE)) continue;
            if (request.partitionsTruncated() || request.partitions().stream().anyMatch(p -> p.topic() instanceof TopicReference.Unresolved)) {
                throw new AssertionEvidenceException("cannot attribute a Produce to the selected partition");
            }
            if (!request.partitions().contains(target)) continue;
            if (request.partitions().size() != 1 || request.responseAttributionUnknown()) {
                throw new AssertionEvidenceException("retry window requires attributable single-partition requests");
            }
            var identity = request.producer().orElseThrow(() -> new AssertionEvidenceException("missing producer identity"));
            var batches = identity.completeBatches().orElseThrow(() -> new AssertionEvidenceException("truncated batch identities"));
            if (request.produceAcks().isEmpty()) throw new AssertionEvidenceException("missing Produce acks");
            boolean profile = nonIdempotent ? identity.producerId() == -1 && identity.producerEpoch() == -1
                    : identity.declared() && identity.producerEpoch() >= 0;
            if (!profile || identity.transactionalId().isPresent() || batches.size() != 1
                    || !batches.get(0).partition().equals(target)
                    // A batch without a producer identity has no meaningful base sequence: the protocol says -1, but
                    // franz-go writes 0. Retry identity for it is the full batch tuple, compared below.
                    || (!nonIdempotent && batches.get(0).baseSequence() < 0)
                    || request.produceAcks().getAsInt() != -1) {
                return AssertionResult.fail(name(), "expected one nontransactional batch with declared producer profile and acks=all");
            }
            if (first == null) {
                if (!request.requestId().equals(fault.requestId()) || request.sequence() >= fault.sequence())
                    return AssertionResult.fail(name(), "first attempt was not the faulted request");
                first = identity;
            } else {
                firstRetrySequence = Math.min(firstRetrySequence, request.sequence());
                if (request.sequence() <= fault.sequence() || !identity.equals(first) || !retries.add(request.requestId())
                        || request.requestId().equals(fault.requestId())) {
                    return AssertionResult.fail(name(), "retry did not preserve the original batch identity");
                }
            }
            attempts++;
        }
        if (attempts < 2) return AssertionResult.fail(name(), "no retry observed");
        boolean clean = false;
        int faultedResponses = 0;
        boolean unknown = false;
        for (var event : evidence.trace()) {
            if (!(event instanceof ScenarioEvent.ResponseWritten response)) continue;
            if (response.requestId().equals(fault.requestId())) {
                if (appliedErrorCode.isEmpty()) return AssertionResult.fail(name(), "faulted response was written");
                faultedResponses++;
                if (response.sequence() <= fault.sequence() || response.sequence() >= firstRetrySequence || response.sequence() > end)
                    return AssertionResult.fail(name(), "faulted error was not written before retry");
                var errors = response.errors().orElseThrow(() -> new AssertionEvidenceException("missing faulted Produce response errors"));
                if (errors.entitiesTruncated() || errors.entities().size() != 1 || !errors.entities().get(0).entity().equals(new ResponseErrors.Entity.Partition(target)))
                    throw new AssertionEvidenceException("incomplete faulted Produce partition identity");
                if (!errors.errorFor(target).map(e -> e.value() == appliedErrorCode.getAsInt()).orElse(false)
                        || !errors.topLevel().map(e -> e.value() == 0).orElse(true))
                    return AssertionResult.fail(name(), "faulted Produce did not report declared error");
            }
            if (response.sequence() <= end && retries.contains(response.requestId())) {
                switch (ResponseReading.reading(response)) {
                    case CLEAN -> {
                        var errors = response.errors().orElseThrow();
                        // A complete but empty response is not an acknowledgement of this partition.
                        if (errors.entities().size() == 1
                                && errors.entities().get(0).entity().equals(new ResponseErrors.Entity.Partition(target))) {
                            clean = true;
                        } else {
                            unknown = true;
                        }
                    }
                    case UNKNOWN -> unknown = true;
                    default -> { }
                }
            }
        }
        if (appliedErrorCode.isPresent() && faultedResponses != 1) return AssertionResult.fail(name(), "expected exactly one faulted error response");
        if (!clean && unknown) throw new AssertionEvidenceException("retry response errors are incomplete");
        return clean ? AssertionResult.pass(name()) : AssertionResult.fail(name(), "no clean retry response before checkpoint");
    }

    /** Value equality: two oracles with the same parameters make the same judgement. */
    @Override public boolean equals(Object other) {
        return other instanceof RetryIdentityOracle that && java.util.Objects.equals(rule, that.rule) && java.util.Objects.equals(partition, that.partition) && java.util.Objects.equals(after, that.after) && java.util.Objects.equals(appliedErrorCode, that.appliedErrorCode) && java.util.Objects.equals(beforeApply, that.beforeApply) && java.util.Objects.equals(nonIdempotent, that.nonIdempotent);
    }

    @Override public int hashCode() { return java.util.Objects.hash(rule, partition, after, appliedErrorCode, beforeApply, nonIdempotent); }
}
