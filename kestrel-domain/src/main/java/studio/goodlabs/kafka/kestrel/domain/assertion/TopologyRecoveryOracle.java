// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.PartitionReference;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.ResponseErrors;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.event.TopicReference;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/** Recovery across a topology move bracketed by quiescent workload checkpoints. Before and after are witnesses at the
 * paused boundary; terminal is taken after workload completion. An absent group selects the
 * partition leader and Produce, a present group selects the coordinator and OffsetCommit.
 * Requires a fully attributable successful selected response on the original broker before the
 * move and on the new broker after it. It does not prove in-flight recovery, client cache state,
 * automatic discovery or that the new route persisted between the two observations. */
public record TopologyRecoveryOracle(TopicPartition partition, Optional<String> group,
        String before, String after, String terminal) implements EvidenceAssertion {
    public TopologyRecoveryOracle {
        Objects.requireNonNull(partition);
        Objects.requireNonNull(group);
        if (group.isPresent() && group.get().isBlank()) throw new IllegalArgumentException("group must be named");
        if (before == null || after == null || terminal == null || before.isBlank() || after.isBlank() || terminal.isBlank()
                || before.equals(after) || before.equals(terminal) || after.equals(terminal)) {
            throw new IllegalArgumentException("three distinct topology witnesses are required");
        }
    }

    @Override public String name() { return "route changed and recovered for " + group.map(g -> g + "/").orElse("") + partition; }

    @Override public List<WitnessRequirement> witnesses() {
        return List.of(before, after, terminal).stream()
                .map(n -> new WitnessRequirement(n, "topology", ConsistencyGuarantee.AT_LEAST_FRONTIER)).toList();
    }

    @Override public Set<CapabilityRequirement> requires() {
        var required = new LinkedHashSet<>(EvidenceAssertion.super.requires());
        for (var capability : List.of(ObservationCapabilities.REQUEST_OBSERVED,
                ObservationCapabilities.RESPONSE_WRITTEN, ObservationCapabilities.RESPONSE_ERRORS)) {
            required.add(new CapabilityRequirement(capability));
        }
        if (group.isPresent()) required.add(new CapabilityRequirement(ObservationCapabilities.GROUP_MEMBER));
        return Set.copyOf(required);
    }

    private record Route(long frontier, int broker, String topicId) {}

    private Route route(Evidence evidence, String name) {
        var witness = evidence.witness(name);
        if (!(witness.query() instanceof StateQuery.Topology query) || witness.frontier().isEmpty()
                || !witness.guarantee().satisfies(ConsistencyGuarantee.AT_LEAST_FRONTIER)
                || !(witness.answer() instanceof StateAnswer.Present present)
                || !(present.value() instanceof StateValue.TopologyValue value)) {
            throw new AssertionEvidenceException("missing ordered topology at " + name);
        }
        int broker;
        String topicId = "";
        if (group.isPresent()) {
            String g = group.get();
            var matches = value.coordinators().stream().filter(c -> c.group().equals(g)).toList();
            if (!query.groups().contains(g) || matches.size() != 1) {
                throw new AssertionEvidenceException("topology does not identify coordinator at " + name);
            }
            broker = matches.get(0).coordinator();
        } else {
            var topics = value.topics().stream().filter(t -> t.topic().equals(partition.topic())).toList();
            if (!query.topics().contains(partition.topic()) || topics.size() != 1 || !topics.get(0).exists()) {
                throw new AssertionEvidenceException("topology does not identify topic at " + name);
            }
            var topic = topics.get(0);
            topicId = topic.topicId();
            var leaders = topic.partitions().stream().filter(p -> p.partition() == partition.partition()).toList();
            if (leaders.size() != 1) throw new AssertionEvidenceException("topology does not identify partition at " + name);
            broker = leaders.get(0).leader();
        }
        if (broker < 0 || !value.brokers().contains(broker)) {
            throw new AssertionEvidenceException("topology does not identify a member broker route at " + name);
        }
        return new Route(witness.frontier().getAsLong(), broker, topicId);
    }

    @Override public AssertionResult evaluate(Evidence evidence) {
        Route old = route(evidence, before), moved = route(evidence, after), end = route(evidence, terminal);
        if (old.frontier() > moved.frontier() || moved.frontier() >= end.frontier()) {
            throw new AssertionEvidenceException("topology witnesses do not order a post-move workload");
        }
        if (old.broker() == moved.broker() || moved.broker() != end.broker()
                || !old.topicId().equals(moved.topicId()) || !moved.topicId().equals(end.topicId())) {
            return AssertionResult.fail(name(), "expected a changed route on the same entity and the new route at completion");
        }
        if (!cleanRequest(evidence, 0, old.frontier(), old.broker())
                || !cleanRequest(evidence, moved.frontier(), end.frontier(), moved.broker())) {
            return AssertionResult.fail(name(), "no clean selected request on the witnessed route before or after the move");
        }
        return AssertionResult.pass(name());
    }

    private boolean cleanRequest(Evidence evidence, long lower, long upper, int broker) {
        var target = new PartitionReference(new TopicReference.Resolved(partition.topic()), partition.partition());
        Map<RequestId, ScenarioEvent.RequestObserved> candidates = new HashMap<>();
        for (var event : evidence.trace()) {
            if (!(event instanceof ScenarioEvent.RequestObserved request)
                    || request.api().value() != (group.isPresent() ? 8 : 0)
                    || request.broker() != broker || request.sequence() <= lower || request.sequence() > upper) continue;
            if (group.isPresent()) {
                var member = request.groupMember().orElseThrow(() -> new AssertionEvidenceException("missing commit group"));
                if (!member.groupId().equals(group.get())) continue;
            }
            if (request.partitionsTruncated() || request.partitions().stream().anyMatch(p -> p.topic() instanceof TopicReference.Unresolved)) {
                throw new AssertionEvidenceException("incomplete selected request identity");
            }
            if (!request.partitions().contains(target)) continue;
            if (request.partitions().size() != 1 || request.responseAttributionUnknown()
                    || candidates.put(request.requestId(), request) != null) {
                throw new AssertionEvidenceException("ambiguous selected request attribution");
            }
        }
        boolean found = false;
        boolean unknown = false;
        Set<RequestId> answered = new LinkedHashSet<>();
        for (var event : evidence.trace()) {
            if (!(event instanceof ScenarioEvent.ResponseWritten response) || !candidates.containsKey(response.requestId())
                    || response.sequence() > upper) continue;
            if (response.sequence() <= candidates.get(response.requestId()).sequence() || !answered.add(response.requestId())) {
                throw new AssertionEvidenceException("invalid selected response attribution");
            }
            if (response.errors().isEmpty()) { unknown = true; continue; }
            var errors = response.errors().get();
            if (errors.entitiesTruncated() || errors.entities().size() != 1
                    || !errors.entities().get(0).entity().equals(new ResponseErrors.Entity.Partition(target))
                    || errors.entities().get(0).group().isPresent()) { unknown = true; continue; }
            if (errors.topLevel().map(e -> e.value() == 0).orElse(true)
                    && errors.entities().get(0).error().value() == 0) found = true;
        }
        if (!found && unknown) throw new AssertionEvidenceException("selected response evidence is incomplete");
        return found;
    }
}
