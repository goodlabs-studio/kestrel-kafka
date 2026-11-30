// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import studio.goodlabs.kafka.kestrel.contract.ConnectionIdentityContract;
import studio.goodlabs.kafka.kestrel.contract.FollowerFetchContract;
import studio.goodlabs.kafka.kestrel.contract.FrameBytesContract;
import studio.goodlabs.kafka.kestrel.contract.FrameCorruptionContract;
import studio.goodlabs.kafka.kestrel.contract.PendingRequestContract;
import studio.goodlabs.kafka.kestrel.contract.ReadHoldContract;
import studio.goodlabs.kafka.kestrel.contract.RetainedResponseContract;
import studio.goodlabs.kafka.kestrel.contract.RuleArmingContract;
import studio.goodlabs.kafka.kestrel.contract.RuleLifetimeContract;

/**
 * A partition of the kfake backend contract suite (see {@link KfakeContractPartitions}): held reads and retained responses (ReadHoldContract is about 58 s).
 * It runs over a sidecar of its own, in whichever fork Gradle gives it.
 */
class KfakeBackendContractReadHoldTest extends KfakeContractPartition
        implements
        ReadHoldContract,
        RetainedResponseContract,
        FollowerFetchContract,
        PendingRequestContract,
        FrameCorruptionContract,
        FrameBytesContract,
        RuleLifetimeContract,
        RuleArmingContract,
        ConnectionIdentityContract {    @org.junit.jupiter.api.Test
    void retainedReleaseAndPeerCloseStress() {
        stressReleaseRacedAgainstPeerClose();
    }
}
