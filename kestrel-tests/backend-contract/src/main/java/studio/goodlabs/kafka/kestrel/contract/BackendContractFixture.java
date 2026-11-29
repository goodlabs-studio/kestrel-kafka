// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import java.util.List;

/**
 * What every contract needs from the backend under test. A backend's test class implements
 * this interface plus the contracts that apply to it: {@link CoreBackendContract} always,
 * {@link HonestyContract} always, and one capability contract for each capability it advertises.
 */
public interface BackendContractFixture {

    /** A fresh backend. Called for each test, so tests cannot leak state into each other. */
    ClusterBackend createBackend();

    /** A cluster the backend under test is expected to be able to start. */
    default ClusterSpecification sampleSpec() {
        return new ClusterSpecification(1, List.of(new TopicSpec("contract-topic", 1)), KafkaTarget.of(3, 7));
    }
}
