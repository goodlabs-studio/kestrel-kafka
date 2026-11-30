// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import studio.goodlabs.kafka.kestrel.contract.AdvertisedHostContract;
import studio.goodlabs.kafka.kestrel.contract.ApiCeilingContract;
import studio.goodlabs.kafka.kestrel.contract.BrokerAvailabilityContract;
import studio.goodlabs.kafka.kestrel.contract.BrokerLifecycleContract;
import studio.goodlabs.kafka.kestrel.contract.CloseBrokerConnectionsContract;
import studio.goodlabs.kafka.kestrel.contract.ControllerContract;
import studio.goodlabs.kafka.kestrel.contract.EndpointsContract;
import studio.goodlabs.kafka.kestrel.contract.MutationCapabilityContract;
import studio.goodlabs.kafka.kestrel.contract.TopicLimitContract;
import studio.goodlabs.kafka.kestrel.contract.TopicsContract;
import studio.goodlabs.kafka.kestrel.contract.TopologyContract;

/**
 * A partition of the kfake backend contract suite (see {@link KfakeContractPartitions}): the broker topology and lifecycle: cluster membership, endpoints (the contracts that pin broker ports by number, which is why they are kept in this one class), availability, topics and the controller. Measured about 65 s of which BrokerLifecycleContract is 60 s.
 * It runs over a sidecar of its own, in whichever fork Gradle gives it.
 */
class KfakeBackendContractBrokerTest extends KfakeContractPartition
        implements
        BrokerLifecycleContract,
        EndpointsContract,
        BrokerAvailabilityContract,
        CloseBrokerConnectionsContract,
        TopologyContract,
        TopicsContract,
        ControllerContract,
        TopicLimitContract,
        ApiCeilingContract,
        AdvertisedHostContract,
        MutationCapabilityContract {}
