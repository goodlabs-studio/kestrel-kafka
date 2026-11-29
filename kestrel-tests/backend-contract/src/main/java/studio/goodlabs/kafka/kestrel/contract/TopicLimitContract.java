// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;

/**
 * Required of a backend that advertises {@code cluster.topic.config.max-message-bytes}: the setting is <em>enforced</em>, not
 * merely stored. The broker itself, with no fault armed, refuses a record batch over a topic's {@code max.message.bytes} with
 * {@code MESSAGE_TOO_LARGE}, applies nothing of it, and acknowledges one within the limit.
 */
public interface TopicLimitContract extends ObservationFixture {

    int LIMIT = 4_000;

    @Test
    default void aTopicsMaximumMessageSizeIsEnforcedByTheBackendItself() {
        Assumptions.assumeTrue(
                createBackend().capabilities().supports(CoreCapabilities.TOPIC_MAX_MESSAGE_BYTES),
                "the maximum message size is not enforced by this backend");
        ObservationTraffic traffic = requireTraffic();
        ClusterSpecification limited = new ClusterSpecification(
                1,
                List.of(new TopicSpec("contract-topic", 1, Map.of("max.message.bytes", Integer.toString(LIMIT)))),
                KafkaTarget.of(3, 7));
        assertThat(limited.derivedRequirements().stream().map(r -> r.id()))
                .as("a scenario that sets the limit needs it enforced")
                .contains(CoreCapabilities.TOPIC_MAX_MESSAGE_BYTES);
        try (ClusterSession session = createBackend().start(limited)) {
            assertThat(traffic.produceWithPayload(session, 3 * LIMIT).errorCode())
                    .as("a batch over the limit is refused by the broker itself: MESSAGE_TOO_LARGE")
                    .isEqualTo(OptionalInt.of(10));
            assertThat(traffic.recordsInLog(session)).as("and none of it was applied").isZero();
            assertThat(traffic.produceWithPayload(session, 100).acknowledged())
                    .as("a record within the limit is acknowledged").isTrue();
            assertThat(traffic.recordsInLog(session)).as("and applied").isEqualTo(1);
        }
    }
}
