// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import studio.goodlabs.kafka.kestrel.contract.HeartbeatFaultContract;
import studio.goodlabs.kafka.kestrel.contract.ScramRotationContract;
import studio.goodlabs.kafka.kestrel.contract.TlsContract;

/**
 * A partition of the kfake backend contract suite (see {@link KfakeContractPartitions}): heartbeat faults, SCRAM rotation and TLS (about 65 s).
 * It runs over a sidecar of its own, in whichever fork Gradle gives it.
 */
class KfakeBackendContractHeartbeatTest extends KfakeContractPartition
        implements
        HeartbeatFaultContract,
        ScramRotationContract,
        TlsContract {}
