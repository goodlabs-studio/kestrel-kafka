// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import studio.goodlabs.kafka.kestrel.contract.GroupLifecycleContract;
import studio.goodlabs.kafka.kestrel.contract.HoldContract;
import studio.goodlabs.kafka.kestrel.contract.StateWitnessContract;
import studio.goodlabs.kafka.kestrel.contract.TopicIncarnationContract;
import studio.goodlabs.kafka.kestrel.contract.TransactionStateContract;

/**
 * A partition of the kfake backend contract suite (see {@link KfakeContractPartitions}): the consumer group lifecycle over the real protocols, request and response holds, and the state witness (about 60 s).
 * It runs over a sidecar of its own, in whichever fork Gradle gives it.
 */
class KfakeBackendContractGroupLifecycleTest extends KfakeContractPartition
        implements
        GroupLifecycleContract,
        HoldContract,
        StateWitnessContract,
        TransactionStateContract,
        TopicIncarnationContract {}
