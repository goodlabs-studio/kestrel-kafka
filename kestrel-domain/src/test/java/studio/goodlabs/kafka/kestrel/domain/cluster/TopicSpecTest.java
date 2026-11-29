// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.cluster;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.ExpandPartitions;

class TopicSpecTest {

    @Test
    void aTopicWithoutConfigsHasNone() {
        assertThat(new TopicSpec("t", 2).configs()).isEmpty();
    }

    @Test
    void configsAreCopiedSoALaterChangeToTheCallersMapDoesNotReachTheSpec() {
        Map<String, String> configs = new HashMap<>(Map.of("retention.ms", "1"));
        TopicSpec spec = new TopicSpec("t", 1, configs);
        configs.put("cleanup.policy", "compact");

        assertThat(spec.configs()).containsOnlyKeys("retention.ms");
    }

    @Test
    void aTopicNeedsANameAndAPartition() {
        assertThatThrownBy(() -> new TopicSpec(" ", 1)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TopicSpec("t", 0)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void autoCreationIsOffByDefaultAndNeedsAPartition() {
        assertThat(new ClusterSpecification(1, java.util.List.of(), studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget.of(3, 7))
                .autoCreation()).isEqualTo(TopicAutoCreation.DISABLED);
        assertThatThrownBy(() -> TopicAutoCreation.enabled(0)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void anAddedBrokerHasNoNegativeId() {
        assertThatThrownBy(() -> ClusterMutation.AddBroker.withId(-1)).isInstanceOf(IllegalArgumentException.class);
        assertThat(ClusterMutation.AddBroker.next().brokerId()).isEmpty();
    }

    @Test
    void aTopicIsExpandedToAtLeastTwoPartitions() {
        assertThatThrownBy(() -> new ExpandPartitions("t", 1)).isInstanceOf(IllegalArgumentException.class);
    }
}
