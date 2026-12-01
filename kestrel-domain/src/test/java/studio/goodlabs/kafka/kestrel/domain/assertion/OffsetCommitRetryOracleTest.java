// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.time.Instant;
import java.util.*;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;

class OffsetCommitRetryOracleTest {
    private static final RuleId RULE = new RuleId("commit-timeout");
    private static final TopicPartition TP = new TopicPartition("t", 0);
    private static final PartitionReference P = new PartitionReference(new TopicReference.Resolved("t"), 0);
    private static final OffsetCommitRetryOracle ORACLE = new OffsetCommitRetryOracle(RULE, "g", TP, "middle", "end");
    private static EventId event(int n) { return new EventId("e" + n); }
    private static RequestId request(String id) { return new RequestId(id); }
    private static ScenarioEvent.RequestObserved commit(int seq, String id, String group, boolean truncated) {
        return new ScenarioEvent.RequestObserved(event(seq), seq, Instant.EPOCH, request(id), KafkaApiKey.of(8),
                (short) 3, 0, List.of(P), truncated, Optional.empty(), Optional.empty(),
                Optional.of(new GroupMember(group, Optional.of(""), Optional.empty(), OptionalInt.empty(), OptionalInt.empty(), OptionalInt.of(-1))),
                OptionalInt.empty(), false, Optional.empty(), Optional.empty());
    }
    private static ScenarioEvent.ResponseWritten response(int seq, String id, int code, int cause, boolean truncated) {
        return new ScenarioEvent.ResponseWritten(event(seq), seq, Instant.EPOCH, request(id), Optional.empty(),
                Optional.of(new ResponseErrors(Optional.empty(), List.of(new ResponseErrors.EntityError(new ResponseErrors.Entity.Partition(P),
                        KafkaErrorCode.of(code))), truncated)), Optional.of(event(cause)));
    }
    private static StateSnapshot witness(String group, int frontier) {
        return new StateSnapshot(new StateQuery.CommittedOffsets(group, Set.of(TP)),
                new StateAnswer.Present(new StateValue.CommittedOffsetsValue(Map.of(TP, 2L))), OptionalLong.of(frontier),
                ConsistencyGuarantee.AT_LEAST_FRONTIER, "test witness");
    }
    private static Evidence evidence(String group, RequestPhase phase, int firstCode, int retryCode, boolean retry,
            boolean truncated, boolean errorsTruncated, int middle, String witnessGroup) {
        var trace = new ArrayList<ScenarioEvent>();
        trace.add(new ScenarioEvent.RuleArmed(event(1), 1, Instant.EPOCH, RULE, Optional.empty()));
        trace.add(commit(2, "first", "g", false));
        trace.add(new ScenarioEvent.FaultApplied(event(3), 3, Instant.EPOCH, RULE, request("first"), phase, "return-error", Optional.of(event(2))));
        trace.add(response(4, "first", firstCode, 3, errorsTruncated));
        if (retry) {
            trace.add(commit(5, "retry", group, truncated));
            trace.add(response(6, "retry", retryCode, 5, false));
        }
        return new Evidence(trace, Map.of("middle", witness(witnessGroup, middle), "end", witness("g", 6)), Optional.empty());
    }
    private static Evidence valid() { return evidence("g", RequestPhase.AFTER_APPLY_BEFORE_RESPONSE, 7, 0, true, false, false, 4, "g"); }
    private static void require(boolean value) { if (!value) throw new AssertionError("unexpected oracle verdict"); }
    @Test void timeoutBeforeWitnessAndCleanRetryAfterPass() { require(ORACLE.evaluate(valid()).passed()); }
    @Test void wrongMechanismOrRecoveryCannotPass() {
        for (var evidence : List.of(
                evidence("g", RequestPhase.BEFORE_APPLY, 7, 0, true, false, false, 4, "g"),
                evidence("g", RequestPhase.AFTER_APPLY_BEFORE_RESPONSE, 0, 0, true, false, false, 4, "g"),
                evidence("g", RequestPhase.AFTER_APPLY_BEFORE_RESPONSE, 7, 7, true, false, false, 4, "g"),
                evidence("other", RequestPhase.AFTER_APPLY_BEFORE_RESPONSE, 7, 0, true, false, false, 4, "g"),
                evidence("g", RequestPhase.AFTER_APPLY_BEFORE_RESPONSE, 7, 0, false, false, false, 4, "g"),
                evidence("g", RequestPhase.AFTER_APPLY_BEFORE_RESPONSE, 7, 0, true, false, false, 5, "g"))) {
            require(!ORACLE.evaluate(evidence).passed());
        }
    }
    @Test void incompleteOrMisattributedEvidenceIsUndecidable() {
        for (var evidence : List.of(
                evidence("g", RequestPhase.AFTER_APPLY_BEFORE_RESPONSE, 7, 0, true, true, false, 4, "g"),
                evidence("g", RequestPhase.AFTER_APPLY_BEFORE_RESPONSE, 7, 0, true, false, true, 4, "g"),
                evidence("g", RequestPhase.AFTER_APPLY_BEFORE_RESPONSE, 7, 0, true, false, false, 4, "other"))) {
            try { ORACLE.evaluate(evidence); throw new AssertionError("incomplete evidence was evaluated"); }
            catch (AssertionEvidenceException expected) { /* fail closed */ }
        }
    }
}
