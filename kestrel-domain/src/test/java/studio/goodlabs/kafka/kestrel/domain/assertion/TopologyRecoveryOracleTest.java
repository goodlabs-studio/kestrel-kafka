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
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;

class TopologyRecoveryOracleTest {
    private static final TopicPartition TP = new TopicPartition("t", 0);
    private static final PartitionReference P = new PartitionReference(new TopicReference.Resolved("t"), 0);

    private static TopologyRecoveryOracle oracle(boolean group) {
        return new TopologyRecoveryOracle(TP, group ? Optional.of("g") : Optional.empty(), "old", "moved", "end");
    }
    private static EventId event(int n) { return new EventId("e" + n); }
    private static RequestId request(int n) { return new RequestId("r" + n); }
    private static ScenarioEvent.RequestObserved sent(boolean group, int n, int broker, String groupId,
            boolean truncated, boolean unknown, PartitionReference partition) {
        return new ScenarioEvent.RequestObserved(event(n), n, Instant.EPOCH, request(n), KafkaApiKey.of(group ? 8 : 0),
                (short) 3, broker, List.of(partition), truncated, Optional.empty(), Optional.empty(),
                group ? Optional.of(new GroupMember(groupId, Optional.empty(), Optional.empty(), OptionalInt.empty())) : Optional.empty(),
                OptionalInt.empty(), unknown, Optional.empty(), Optional.empty());
    }
    private static ScenarioEvent.ResponseWritten received(int n, int cause, int error, boolean truncated) {
        return new ScenarioEvent.ResponseWritten(event(n), n, Instant.EPOCH, request(cause), Optional.empty(),
                Optional.of(new ResponseErrors(Optional.empty(), List.of(new ResponseErrors.EntityError(
                        new ResponseErrors.Entity.Partition(P), KafkaErrorCode.of(error))), truncated)), Optional.of(event(cause)));
    }
    private static StateSnapshot witness(boolean group, int broker, int frontier, String topicId) {
        var query = group ? new StateQuery.Topology(Set.of(), Set.of("g")) : StateQuery.Topology.ofTopics("t");
        var value = new StateValue.TopologyValue(List.of(0, 1), group ? List.of() : List.of(
                new StateValue.TopicTopology("t", true, topicId, 1, List.of(new StateValue.PartitionLeader(0, broker, OptionalInt.empty())))),
                group ? List.of(new StateValue.GroupCoordinator("g", broker)) : List.of());
        return new StateSnapshot(query, new StateAnswer.Present(value), OptionalLong.of(frontier),
                ConsistencyGuarantee.AT_LEAST_FRONTIER, "test topology");
    }
    private static Evidence evidence(boolean group, int moved, int end, int finalRoute, String finalGroup,
            PartitionReference finalPartition, int finalError, boolean cutRequest, boolean cutResponse, boolean unknown,
            int movedFrontier, String finalTopicId) {
        var trace = List.<ScenarioEvent>of(sent(group, 1, 0, "g", false, false, P), received(2, 1, 0, false),
                sent(group, 3, finalRoute, finalGroup, cutRequest, unknown, finalPartition), received(4, 3, finalError, cutResponse));
        return new Evidence(trace, Map.of("old", witness(group, 0, 2, "id"),
                "moved", witness(group, moved, movedFrontier, "id"), "end", witness(group, end, 4, finalTopicId)), Optional.empty());
    }
    private static Evidence valid(boolean group) { return evidence(group, 1, 1, 1, "g", P, 0, false, false, false, 2, "id"); }
    private static void check(boolean condition) { if (!condition) throw new AssertionError("unexpected topology verdict"); }
    private static void invalid(Runnable run) {
        try { run.run(); } catch (AssertionEvidenceException expected) { return; }
        throw new AssertionError("incomplete topology evidence was judged");
    }
    @Test void changedLeaderAndCoordinatorWithCleanResponsesPass() {
        for (boolean group : List.of(false, true)) check(oracle(group).evaluate(valid(group)).passed());
    }
    @Test void noMoveWrongRouteReversionAndWrongResponseFail() {
        for (boolean group : List.of(false, true)) {
            var oracle = oracle(group);
            check(!oracle.evaluate(evidence(group, 0, 0, 0, "g", P, 0, false, false, false, 2, "id")).passed());
            check(!oracle.evaluate(evidence(group, 1, 1, 0, "g", P, 0, false, false, false, 2, "id")).passed());
            check(!oracle.evaluate(evidence(group, 1, 0, 1, "g", P, 0, false, false, false, 2, "id")).passed());
            check(!oracle.evaluate(evidence(group, 1, 1, 1, "g", P, 6, false, false, false, 2, "id")).passed());
            check(!oracle.evaluate(evidence(group, 1, 1, 1, "g", new PartitionReference(new TopicReference.Resolved("other"), 0),
                    0, false, false, false, 2, "id")).passed());
        }
        check(!oracle(false).evaluate(evidence(false, 1, 1, 1, "g", P, 0, false, false, false, 2, "recreated")).passed());
        check(!oracle(true).evaluate(evidence(true, 1, 1, 1, "other", P, 0, false, false, false, 2, "id")).passed());
    }
    @Test void incompleteOrUnorderedEvidenceCannotPass() {
        for (boolean group : List.of(false, true)) {
            var oracle = oracle(group);
            invalid(() -> oracle.evaluate(evidence(group, 1, 1, 1, "g", P, 0, true, false, false, 2, "id")));
            invalid(() -> oracle.evaluate(evidence(group, 1, 1, 1, "g", P, 0, false, true, false, 2, "id")));
            invalid(() -> oracle.evaluate(evidence(group, 1, 1, 1, "g", P, 0, false, false, true, 2, "id")));
            invalid(() -> oracle.evaluate(evidence(group, 1, 1, 1, "g", P, 0, false, false, false, 1, "id")));
            invalid(() -> oracle.evaluate(evidence(group, 1, 1, 1, "g", P, 0, false, false, false, 4, "id")));
        }
    }
}
