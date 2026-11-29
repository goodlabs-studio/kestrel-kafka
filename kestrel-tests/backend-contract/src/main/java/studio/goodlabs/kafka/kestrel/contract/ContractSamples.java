// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;

/** Inputs used by contract tests that only need some well-formed value. */
final class ContractSamples {

    private ContractSamples() {}

    static FaultRule faultRule(String id) {
        return new FaultRule(
                new RuleId(id),
                RequestSelector.of(
                        KnownKafkaIds.PRODUCE,
                        "contract-topic",
                        0,
                        new Occurrence(1, OccurrenceScope.TOPIC_PARTITION)),
                RequestPhase.BEFORE_APPLY,
                new RuleAction.ReturnError(KnownKafkaIds.REQUEST_TIMED_OUT));
    }

    static ClusterMutation mutation() {
        return new ClusterMutation.MoveLeader(new TopicPartition("contract-topic", 0), new BrokerId(0));
    }

    static StateRequest stateQuery() {
        return StateRequest.unordered(
                new StateQuery.PartitionOffsets(java.util.Set.of(new TopicPartition("contract-topic", 0))));
    }
}
