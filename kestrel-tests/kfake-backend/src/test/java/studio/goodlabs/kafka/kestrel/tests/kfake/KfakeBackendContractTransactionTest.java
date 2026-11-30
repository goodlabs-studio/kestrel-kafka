// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import studio.goodlabs.kafka.kestrel.contract.CompactionContract;
import studio.goodlabs.kafka.kestrel.contract.FetchFaultContract;
import studio.goodlabs.kafka.kestrel.contract.SecurityContract;
import studio.goodlabs.kafka.kestrel.contract.TransactionAmbiguityContract;
import studio.goodlabs.kafka.kestrel.contract.TransactionFaultContract;
import studio.goodlabs.kafka.kestrel.contract.TransactionVisibilityContract;

/**
 * A partition of the kfake backend contract suite (see {@link KfakeContractPartitions}): transactions, fetch faults, security and compaction (about 58 s).
 * It runs over a sidecar of its own, in whichever fork Gradle gives it.
 */
class KfakeBackendContractTransactionTest extends KfakeContractPartition
        implements
        TransactionVisibilityContract,
        TransactionAmbiguityContract,
        TransactionFaultContract,
        FetchFaultContract,
        SecurityContract,
        CompactionContract {}
