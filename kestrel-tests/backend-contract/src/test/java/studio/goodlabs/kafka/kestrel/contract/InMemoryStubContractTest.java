// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.backends.inmemory.InMemoryBackend;

/**
 * The stub advertises no capabilities, so it runs only the mandatory contracts. It
 * deliberately does not implement {@link FaultArmingContract}. It does implement {@link TopicsContract}, whose
 * tests then show that every topic operation is refused rather than ignored.
 */
class InMemoryStubContractTest
        implements CoreBackendContract, HonestyContract, TopicsContract, MutationCapabilityContract, BrokerLifecycleContract {

    @Override
    public ClusterBackend createBackend() {
        return new InMemoryBackend();
    }
}
