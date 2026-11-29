// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.cluster;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;

class ClusterSpecificationTest {

    private static final TopicSpec ORDERS = new TopicSpec("orders", 1);

    private static ClusterSpecification plain() {
        return new ClusterSpecification(3, List.of(ORDERS), KafkaTarget.of(3, 7));
    }

    private static java.util.Set<CapabilityId> ids(ClusterSpecification spec) {
        return spec.derivedRequirements().stream().map(CapabilityRequirement::id).collect(Collectors.toSet());
    }

    @Test
    void aPlainSpecificationAsksForNothing() {
        assertThat(ids(plain())).isEmpty();
    }

    @Test
    void eachOptionAsksForItsOwnCapability() {
        assertThat(ids(plain().withEndpoints(BrokerEndpoints.advertising("0.0.0.0", "kafka.test"))))
                .containsExactly(CoreCapabilities.CLUSTER_ENDPOINTS);
        assertThat(ids(plain().withTopics(List.of(ORDERS.withConfig("retention.ms", "1000")))))
                .containsExactly(CoreCapabilities.TOPIC_CONFIG);
        assertThat(ids(plain().withAutoCreation(TopicAutoCreation.enabled(1))))
                .containsExactly(CoreCapabilities.TOPIC_AUTO_CREATE);
    }

    @Test
    void theOptionsAreIndependentSoAllOfThemAreAskedAtOnce() {
        ClusterSpecification all = plain()
                .withEndpoints(BrokerEndpoints.advertising("0.0.0.0", "kafka.test"))
                .withTopics(List.of(ORDERS.withConfig("retention.ms", "1000")))
                .withAutoCreation(TopicAutoCreation.enabled(1));

        assertThat(ids(all))
                .containsExactlyInAnyOrder(
                        CoreCapabilities.CLUSTER_ENDPOINTS,
                        CoreCapabilities.TOPIC_CONFIG,
                        CoreCapabilities.TOPIC_AUTO_CREATE);
    }
}
