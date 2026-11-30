// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import studio.goodlabs.kafka.kestrel.contract.BrokerPredicateContract;
import studio.goodlabs.kafka.kestrel.contract.ClusterMutationContract;
import studio.goodlabs.kafka.kestrel.contract.CoordinatorDiscoveryFaultContract;
import studio.goodlabs.kafka.kestrel.contract.CoordinatorKeysContract;
import studio.goodlabs.kafka.kestrel.contract.CoordinatorMoveContract;
import studio.goodlabs.kafka.kestrel.contract.CoordinatorRehashContract;
import studio.goodlabs.kafka.kestrel.contract.GroupJoinFaultContract;
import studio.goodlabs.kafka.kestrel.contract.GroupMemberContract;
import studio.goodlabs.kafka.kestrel.contract.GroupStateContract;
import studio.goodlabs.kafka.kestrel.contract.ListOffsetsFaultContract;
import studio.goodlabs.kafka.kestrel.contract.LogStartContract;
import studio.goodlabs.kafka.kestrel.contract.MutationTriggerContract;
import studio.goodlabs.kafka.kestrel.contract.OffsetCommitFaultContract;
import studio.goodlabs.kafka.kestrel.contract.OffsetFetchFaultContract;
import studio.goodlabs.kafka.kestrel.contract.RequestGroupsContract;

/**
 * A partition of the kfake backend contract suite (see {@link KfakeContractPartitions}): the group coordinator: join and sync faults, rebalance, group state, offsets and the coordinator moves (about 60 s).
 * It runs over a sidecar of its own, in whichever fork Gradle gives it.
 */
class KfakeBackendContractGroupJoinTest extends KfakeContractPartition
        implements
        GroupJoinFaultContract,
        CoordinatorRehashContract,
        GroupStateContract,
        GroupMemberContract,
        CoordinatorDiscoveryFaultContract,
        OffsetFetchFaultContract,
        OffsetCommitFaultContract,
        ListOffsetsFaultContract,
        CoordinatorKeysContract,
        RequestGroupsContract,
        ClusterMutationContract,
        BrokerPredicateContract,
        MutationTriggerContract,
        CoordinatorMoveContract,
        LogStartContract {}
