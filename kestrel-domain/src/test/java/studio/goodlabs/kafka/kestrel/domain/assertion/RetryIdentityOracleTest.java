// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.*;

class RetryIdentityOracleTest {
    private static final RuleId RULE = new RuleId("lost");
    private static final TopicPartition TP = new TopicPartition("t", 0);
    private static final PartitionReference P = new PartitionReference(new TopicReference.Resolved("t"), 0);
    private static final RetryIdentityOracle ORACLE = new RetryIdentityOracle(RULE, TP, "retry");
    private static final Instant NOW = Instant.EPOCH;
    private static EventId event(int n) { return new EventId("e" + n); }
    private static RequestId request(String id) { return new RequestId(id); }
    private static ScenarioEvent.RequestObserved produce(int seq, String id, long pid, int base, int acks, boolean truncated) {
        return new ScenarioEvent.RequestObserved(event(seq), seq, NOW, request(id), KnownKafkaIds.PRODUCE,
                (short) 9, 0, List.of(P), false,
                Optional.of(new ProducerIdentity(pid, (short) (pid == -1 ? -1 : 0), Optional.empty(),
                        List.of(new ProducerIdentity.ProducedBatch(P, base)), truncated)),
                Optional.empty(), Optional.empty(), OptionalInt.empty(), false, Optional.empty(), OptionalInt.of(acks), Optional.empty());
    }
    private static ScenarioEvent.ResponseWritten response(int seq, String id, boolean truncated) {
        return new ScenarioEvent.ResponseWritten(event(seq), seq, NOW, request(id), Optional.empty(),
                Optional.of(new ResponseErrors(Optional.empty(), List.of(new ResponseErrors.EntityError(
                        new ResponseErrors.Entity.Partition(P), KnownKafkaIds.NONE)), truncated)), Optional.of(event(id.equals("one") ? 2 : 4)));
    }
    private static Evidence evidence(long pid, int base, int acks, boolean truncated, boolean lostResponseWritten, boolean retry, boolean errorsTruncated) {
        // "disconnect" is the action kind a backend records for an applied disconnect (kfake session.go).
        return evidence(pid, base, acks, truncated, lostResponseWritten, retry, errorsTruncated, "disconnect");
    }
    private static Evidence evidence(long pid, int base, int acks, boolean truncated, boolean lostResponseWritten, boolean retry,
            boolean errorsTruncated, String actionKind) {
        var trace = new java.util.ArrayList<ScenarioEvent>();
        trace.add(new ScenarioEvent.RuleArmed(event(1), 1, NOW, RULE, Optional.empty()));
        trace.add(produce(2, "one", 42, 1, -1, false));
        trace.add(new ScenarioEvent.FaultApplied(event(3), 3, NOW, RULE, request("one"),
                RequestPhase.AFTER_APPLY_BEFORE_RESPONSE, actionKind, Optional.of(event(2))));
        if (retry) {
            trace.add(produce(4, "two", pid, base, acks, truncated));
            trace.add(response(5, "two", errorsTruncated));
        }
        if (lostResponseWritten) trace.add(response(6, "one", false));
        var state = new StateSnapshot(new StateQuery.PartitionOffsets(Set.of(TP)),
                new StateAnswer.Present(new StateValue.PartitionOffsetsValue(Map.of(TP, new StateValue.PartitionOffset(0, 2, OptionalLong.empty())))),
                OptionalLong.of(5), ConsistencyGuarantee.AT_LEAST_FRONTIER, "test witness");
        return new Evidence(trace, Map.of("retry", state), Optional.empty());
    }
    private static void require(boolean condition, String message) { if (!condition) throw new AssertionError(message); }
    @Test void sameBatchAndCleanRetryPass() {
        require(ORACLE.evaluate(evidence(42, 1, -1, false, false, true, false)).passed(), "same batch must pass");
    }
    @Test void beforeApplyAndPlainProfileCannotBeSubstitutedForAppliedIdempotence() {
        var applied=evidence(42,1,-1,false,false,true,false);
        var before=new RetryIdentityOracle(RULE,TP,"retry",OptionalInt.empty(),true,false);
        var plain=new RetryIdentityOracle(RULE,TP,"retry",OptionalInt.empty(),true,true);
        var trace=new java.util.ArrayList<ScenarioEvent>(applied.trace());
        trace.set(2,new ScenarioEvent.FaultApplied(event(3),3,NOW,RULE,request("one"),RequestPhase.BEFORE_APPLY,"disconnect",Optional.of(event(2))));
        var unapplied=new Evidence(trace,Map.of("retry",applied.witness("retry")),Optional.empty());
        require(before.evaluate(unapplied).passed(),"before-apply retry must pass");
        require(!ORACLE.evaluate(unapplied).passed(),"applied oracle must reject before-apply");
        require(!before.evaluate(applied).passed(),"unapplied oracle must reject after-apply");
        require(!plain.evaluate(unapplied).passed(),"plain producer cannot use idempotent identity");
        trace.set(1,produce(2,"one",-1,-1,-1,false));trace.set(3,produce(4,"two",-1,-1,-1,false));
        var nonIdempotent=new Evidence(trace,Map.of("retry",applied.witness("retry")),Optional.empty());
        require(plain.evaluate(nonIdempotent).passed(),"plain retry must pass with plain wire identity");
        require(!before.evaluate(nonIdempotent).passed(),"idempotent oracle must reject plain wire identity");
    }
    @Test void plainProducerWithBaseSequenceZeroIsAcceptedAsFranzGoWritesIt() {
        // franz-go sends producer id/epoch -1 but a zero base sequence for a non-idempotent batch.
        var applied=evidence(42,1,-1,false,false,true,false);
        var plain=new RetryIdentityOracle(RULE,TP,"retry",OptionalInt.empty(),true,true);
        var trace=new java.util.ArrayList<ScenarioEvent>(applied.trace());
        trace.set(2,new ScenarioEvent.FaultApplied(event(3),3,NOW,RULE,request("one"),RequestPhase.BEFORE_APPLY,"disconnect",Optional.of(event(2))));
        trace.set(1,produce(2,"one",-1,0,-1,false));trace.set(3,produce(4,"two",-1,0,-1,false));
        require(plain.evaluate(new Evidence(trace,Map.of("retry",applied.witness("retry")),Optional.empty())).passed(),
                "plain retry with base sequence 0 must pass");
        trace.set(3,produce(4,"two",-1,1,-1,false));
        require(!plain.evaluate(new Evidence(trace,Map.of("retry",applied.witness("retry")),Optional.empty())).passed(),
                "a retry that changes the batch tuple must still fail");
    }
    @Test void deliberateIdentityAndAckFlawsFail() {
        for (var e : List.of(evidence(43, 1, -1, false, false, true, false),
                evidence(42, 2, -1, false, false, true, false), evidence(42, 1, 1, false, false, true, false),
                evidence(42, 1, -1, false, true, true, false), evidence(42, 1, -1, false, false, false, false))) {
            require(!ORACLE.evaluate(e).passed(), "deliberate flaw must fail its assertion");
        }
    }
    @Test void aResetIsNotAnOrderlyDisconnect() {
        require(!ORACLE.evaluate(evidence(42, 1, -1, false, false, true, false, "reset")).passed(),
                "a reset fault must not satisfy the disconnect oracle");
    }
    @Test void truncatedEvidenceCannotPass() {
        for (var e : List.of(evidence(42, 1, -1, true, false, true, false),
                evidence(42, 1, -1, false, false, true, true))) {
            try { ORACLE.evaluate(e); throw new AssertionError("incomplete evidence must be undecidable"); }
            catch (AssertionEvidenceException expected) { /* fail closed */ }
        }
    }
    @Test void appliedErrorRequiresTheDeclaredResponseBeforeTheIdenticalRetry() {
        var oracle = new RetryIdentityOracle(RULE, TP, "retry", OptionalInt.of(7));
        var base = evidence(42, 1, -1, false, false, true, false, "return-error");
        // A synthetic timeline with a faulted response before the retry.
        var trace = new java.util.ArrayList<ScenarioEvent>(base.trace().subList(0,3));
        trace.add(new ScenarioEvent.ResponseWritten(event(4), 4, NOW, request("one"), Optional.empty(),
                Optional.of(new ResponseErrors(Optional.empty(), List.of(new ResponseErrors.EntityError(
                        new ResponseErrors.Entity.Partition(P), KnownKafkaIds.REQUEST_TIMED_OUT)), false)), Optional.of(event(2))));
        trace.add(produce(5,"two",42,1,-1,false));
        trace.add(new ScenarioEvent.ResponseWritten(event(6), 6, NOW, request("two"), Optional.empty(),
                Optional.of(new ResponseErrors(Optional.empty(), List.of(new ResponseErrors.EntityError(
                        new ResponseErrors.Entity.Partition(P), KnownKafkaIds.NONE)), false)), Optional.of(event(5))));
        var state = new StateSnapshot(new StateQuery.PartitionOffsets(Set.of(TP)),
                new StateAnswer.Present(new StateValue.PartitionOffsetsValue(Map.of(TP, new StateValue.PartitionOffset(0, 2, OptionalLong.empty())))),
                OptionalLong.of(6), ConsistencyGuarantee.AT_LEAST_FRONTIER, "test witness");
        var good = new Evidence(trace, Map.of("retry",state), Optional.empty());
        require(oracle.evaluate(good).passed(), "declared error and identical retry must pass");
        require(!new RetryIdentityOracle(RULE, TP, "retry", OptionalInt.of(6)).evaluate(good).passed(), "wrong error must fail");
        require(!ORACLE.evaluate(good).passed(), "error response must not satisfy disconnect oracle");
        require(!oracle.evaluate(base).passed(), "no faulted response must fail");
    }
}
